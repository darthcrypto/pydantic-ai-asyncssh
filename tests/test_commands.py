"""Command transport tests beyond the Pydantic AI conformance suite."""

from __future__ import annotations

import asyncio

import pytest
from pydantic_ai.workspaces import WorkspaceOutputLimitError, WorkspaceTimeoutError

from pydantic_ai_asyncssh._commands import CommandMixin, _Job, _line

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("invalid", ["A=bad", "", "x; echo bad", "x.y", "1x"])
def test_reject_invalid_env_name(invalid: str) -> None:
    with pytest.raises(ValueError):
        _line(["true"], False, {invalid: "123"})


def test_no_silent_truncation_at_nul() -> None:
    with pytest.raises(ValueError):
        _line(["printf", "foo\0bar"], False, {})
    with pytest.raises(ValueError):
        _line(["true"], False, {"FOO": "foo\0bar"})


def test_frames_split_across_packets_and_unrelated_banners() -> None:
    payload = b"\x00\xe2\x80\x94\xff\n"
    job = _Job(len(payload) * 2)

    def frame(number: int) -> bytes:
        return f"\0{job.marker}{number:010d}\0".encode()

    for stream in (None, 1):
        for b in b"welcome\n" + frame(123) + payload + frame(255) + b"ignored":
            job.data_received(bytes([b]), stream)
    assert job.done.is_set() and not job.overflow
    assert job.status == [255, 255] and job.pid == 123
    assert job.output() == {"stdout": "\0—�\n", "stderr": "\0—�\n"}


@pytest.mark.integration
async def test_argv_and_env_are_literal(backend: CommandMixin, monkeypatch: pytest.MonkeyPatch) -> None:
    tricky = "a'b\"c\n$(printf expanded) * ; > ++ | #"
    monkeypatch.setattr(backend, "env", {"ACCOUNT": "default", "INHERITED": "ok"})
    res = await backend.run(
        ["sh", "-c", 'printf "%s|%s|%s" "$ACCOUNT" "$INHERITED" "$1"', "sh", tricky],
        env={"ACCOUNT": tricky},
    )
    assert res.stdout == f"{tricky}|ok|{tricky}"
    assert (await backend.run('printf %s "$ACCOUNT"', shell=True)).stdout == "default"


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan")])
@pytest.mark.integration
async def test_invalid_timeout(backend: CommandMixin, timeout: float) -> None:
    with pytest.raises(ValueError):
        await backend.run(["true"], timeout=timeout)


@pytest.mark.integration
async def test_255_is_a_valid_remote_exit_code(backend: CommandMixin) -> None:
    result = await backend.run("printf out; printf err >&2; exit 255", shell=True)
    assert (result.stdout, result.stderr, result.exit_code) == ("out", "err", 255)


@pytest.mark.integration
async def test_concurrent_commands_share_transport_not_io(
    backend: CommandMixin,
) -> None:
    conn = await backend._get_connection()
    results = await asyncio.gather(
        *(backend.run('printf %s "$VALUE"', shell=True, env={"VALUE": str(n)}) for n in range(12))
    )
    assert [r.stdout for r in results] == [str(n) for n in range(12)]
    assert await backend._get_connection() is conn


@pytest.mark.integration
async def test_inclusive_combined_limit(backend: CommandMixin, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backend, "output_limit", 8)
    ok = await backend.run("printf 1234; printf abcd >&2", shell=True)
    assert (ok.stdout, ok.stderr) == ("1234", "abcd")
    with pytest.raises(WorkspaceOutputLimitError) as caught:
        await backend.run("printf 1234; printf abcde >&2; sleep 30", shell=True, timeout=5)
    assert caught.value.limit == 8
    assert (await backend.run("printf ready", shell=True)).stdout == "ready"


@pytest.mark.integration
async def test_timeout_preserves_partial_output_and_connection(
    backend: CommandMixin, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = await backend._get_connection()
    monkeypatch.setattr(backend, "command_timeout", 1.0)
    with pytest.raises(WorkspaceTimeoutError) as caught:
        await backend.run("printf out; printf err >&2; exec sleep 30", shell=True)
    assert caught.value.stdout == "out"
    assert caught.value.stderr.startswith("err")
    assert (await backend.run(["true"], timeout=5)).exit_code == 0
    assert await backend._get_connection() is conn


async def test_late_ack_on_cancel_releases_slot_once():
    from unittest.mock import AsyncMock, Mock

    entered = asyncio.Event()
    complete = asyncio.Event()
    channel = Mock()

    async def open_channel(*args, **kwargs):
        entered.set()
        await complete.wait()
        return channel, None

    job = _Job(1024)
    slots = asyncio.BoundedSemaphore(1)
    await slots.acquire()
    conn = Mock()
    conn.create_session = AsyncMock(side_effect=open_channel)
    opening = asyncio.create_task(job.open(conn))
    await entered.wait()
    opening.cancel()
    with pytest.raises(asyncio.CancelledError):
        await opening
    job.finish(slots)
    assert slots.locked()
    complete.set()
    for _ in range(10):
        await asyncio.sleep(0)
        if channel.close.called:
            break
    channel.close.assert_called_once()
    channel.write.assert_not_called()
    job.connection_lost(None)
    job.connection_lost(None)
    assert not slots.locked()


@pytest.mark.parametrize("temporary", [True, False])
async def test_only_transient_channel_open_failures_are_retried(temporary):
    from unittest.mock import AsyncMock, Mock

    from asyncssh import ChannelOpenError
    from asyncssh.constants import OPEN_ADMINISTRATIVELY_PROHIBITED, OPEN_CONNECT_FAILED

    conn = Mock()
    conn.is_closed.return_value = False
    reason = OPEN_CONNECT_FAILED if temporary else OPEN_ADMINISTRATIVELY_PROHIBITED
    channel = Mock()
    conn.create_session = AsyncMock(side_effect=[ChannelOpenError(reason, "open failed"), (channel, None)])
    job = _Job(1024)
    if temporary:
        assert await job.open(conn) is channel
        assert conn.create_session.await_count == 2
    else:
        with pytest.raises(ChannelOpenError):
            await job.open(conn)
        assert conn.create_session.await_count == 1
    channel.write.assert_not_called()


async def test_interruption_after_sending_script_never_replays(monkeypatch):
    from unittest.mock import AsyncMock, Mock

    from pydantic_ai.workspaces import WorkspaceUnavailableError

    from pydantic_ai_asyncssh import AsyncSSHWorkspaceBackend

    backend = AsyncSSHWorkspaceBackend("fixture.invalid")
    conn = Mock()
    channel = Mock()

    async def create(factory, *args, **kwargs):
        session = factory()
        channel.write.side_effect = lambda data: session.connection_lost(OSError("link lost"))
        return channel, session

    conn.create_session = AsyncMock(side_effect=create)
    monkeypatch.setattr(backend, "working_dir", AsyncMock(return_value="/workspace"))
    monkeypatch.setattr(backend, "_get_connection", AsyncMock(return_value=conn))
    with pytest.raises(WorkspaceUnavailableError):
        await backend.run(["example"])
    conn.create_session.assert_awaited_once()
    channel.write.assert_called_once()
    await backend.aclose()


@pytest.mark.integration
async def test_repeated_bursts_over_server_channel_limit(backend):
    """Queue above OpenSSH's channel limit and verify all 280 command results."""
    conn = await backend._get_connection()
    for burst, width in enumerate([12] * 10 + [32] * 5):
        values = [f"{burst}.{slot}" for slot in range(width)]
        results = await asyncio.gather(*(backend.run(["printf", "%s", v], timeout=30) for v in values))
        assert [(r.stdout, r.stderr, r.exit_code) for r in results] == [(v, "", 0) for v in values]
    assert await backend._get_connection() is conn
