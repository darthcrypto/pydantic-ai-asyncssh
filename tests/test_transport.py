"""Offline validation and live lifecycle tests for the public backend."""

from __future__ import annotations

import asyncio
import posixpath
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import asyncssh
import pytest
from pydantic_ai.workspaces import WorkspaceTimeoutError, WorkspaceUnavailableError

from pydantic_ai_asyncssh import AsyncSSHWorkspaceBackend

pytestmark = pytest.mark.anyio
Factory = Callable[..., AsyncSSHWorkspaceBackend]


@pytest.mark.parametrize(
    "invalid",
    [
        {"host": ""},
        {"host": "-alias"},
        {"host": "user@host"},
        {"host": "host name"},
        {"host": "ssh://host"},
        {"host": "host\x00"},
        {"port": 0},
        {"port": 65536},
        {"port": True},
        {"username": ""},
        {"username": "user\x00"},
        {"working_dir": ""},
        {"working_dir": "/dir\x00"},
        {"known_hosts": None},
        {"known_hosts": " "},
        {"client_keys": []},
        {"client_keys": "one-string"},
        {"env": {"1INVALID": "name"}},
        {"env": {"NAME": "malformed\x00value"}},
        {"max_commands": 0},
        {"max_commands": True},
        {"output_limit": -1},
        {"max_file_bytes": 0},
        {"connect_timeout": None},
        {"connect_timeout": 0},
        {"io_timeout": float("inf")},
        {"command_timeout": float("nan")},
        {"command_timeout": False},
        {"keepalive_interval": -1},
    ],
)
def test_reject_invalid_configuration(invalid: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        AsyncSSHWorkspaceBackend(**{"host": "fixture.invalid", **invalid})


async def test_lazy_creation_and_terminal_close(monkeypatch: pytest.MonkeyPatch) -> None:
    connect = AsyncMock(side_effect=AssertionError("Unexpected connection"))
    monkeypatch.setattr(asyncssh, "connect", connect)
    backend = AsyncSSHWorkspaceBackend("fixture.invalid", max_file_bytes=None, io_timeout=None)
    assert backend.ref is None
    assert not backend.closed
    await backend.aclose()
    await backend.aclose()
    assert backend.closed
    with pytest.raises(WorkspaceUnavailableError):
        await backend.working_dir()
    connect.assert_not_called()


async def test_connect_deadline_and_safe_failure_message(monkeypatch: pytest.MonkeyPatch) -> None:
    async def stalled(**kwargs: Any) -> asyncssh.SSHClientConnection:
        await asyncio.sleep(5)
        raise AssertionError("Expected deadline")

    monkeypatch.setattr(asyncssh, "connect", stalled)
    backend = AsyncSSHWorkspaceBackend("fixture.invalid", connect_timeout=0.05)
    try:
        with pytest.raises(WorkspaceTimeoutError):
            await backend.working_dir()
        assert backend.ref is None
        monkeypatch.setattr(asyncssh, "connect", AsyncMock(side_effect=OSError("opaque-detail")))
        with pytest.raises(WorkspaceUnavailableError) as error:
            await backend.working_dir()
        assert "opaque-detail" not in str(error.value)
        assert backend.ref is None
    finally:
        await backend.aclose()


@pytest.mark.integration
async def test_unknown_host_key_rejected(factory: Factory, tmp_path: Path) -> None:
    empty = tmp_path / "known_hosts"
    empty.write_text("", encoding="utf-8")
    backend = factory(known_hosts=empty)
    with pytest.raises(WorkspaceUnavailableError) as error:
        await backend.working_dir()
    assert isinstance(error.value.__cause__, asyncssh.HostKeyNotVerifiable)
    assert backend.ref is None


@pytest.mark.integration
async def test_lifetime_and_reference_identity(factory: Factory, sandbox: str) -> None:
    backend = factory(instance_id="first")
    assert backend.ref is None
    with pytest.raises(LookupError, match="context body"):
        async with backend as entered:
            assert entered is backend
            assert await backend.working_dir() == sandbox
            ref = backend.ref
            assert ref is not None and ref.provider == "asyncssh"
            assert factory(instance_id="first").matches_ref(ref)
            assert not factory(instance_id="other").matches_ref(ref)
            raise LookupError("context body")
    assert backend.closed
    await backend.aclose()
    with pytest.raises(WorkspaceUnavailableError):
        await backend.stat(sandbox)


@pytest.mark.integration
async def test_one_connection_per_generation_and_reconnect(
    factory: Factory, sandbox: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Capture test connections at the library boundary to force a network loss
    # without requiring access to any backend internals or server processes.
    original = asyncssh.connect
    connections: list[asyncssh.SSHClientConnection] = []

    async def observe(**kwargs: Any) -> asyncssh.SSHClientConnection:
        connection = await original(**kwargs)
        connections.append(connection)
        return connection

    monkeypatch.setattr(asyncssh, "connect", observe)
    backend = factory()
    path = posixpath.join(sandbox, "before-disconnect")
    dirs = await asyncio.gather(*(backend.working_dir() for _ in range(4)))
    assert dirs == [sandbox] * 4
    await backend.write_bytes(path, b"persisted")
    assert (await backend.run(["true"])).exit_code == 0
    assert len(connections) == 1
    ref = backend.ref
    connections[0].abort()
    await connections[0].wait_closed()

    reads = await asyncio.gather(*(backend.read_bytes(path) for _ in range(4)))
    assert reads == [b"persisted"] * 4
    assert len(connections) == 2
    assert backend.ref == ref
    await backend.aclose()
    assert all(conn.is_closed() for conn in connections)


@pytest.mark.integration
async def test_non_directory_cannot_become_workspace(
    factory: Factory, sandbox: str, control: asyncssh.SFTPClient
) -> None:
    path = posixpath.join(sandbox, "file")
    async with control.open(path, "xb") as file:
        await file.write(b"ordinary file")
    backend = factory(working_dir=path)
    with pytest.raises(WorkspaceUnavailableError):
        await backend.working_dir()
    assert backend.ref is None
