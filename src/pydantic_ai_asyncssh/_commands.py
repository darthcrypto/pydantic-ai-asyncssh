"""POSIX commands over independent exec channels on the backend's SSH connection."""

from __future__ import annotations

import asyncio
import math
import re
import secrets
import shlex
from collections.abc import Mapping
from contextlib import suppress

import anyio
import asyncssh
from asyncssh.constants import OPEN_CONNECT_FAILED, OPEN_RESOURCE_SHORTAGE
from pydantic_ai.workspaces import (
    CommandResult,
    WorkspaceCommand,
    WorkspaceOutputLimitError,
    WorkspaceTimeoutError,
    WorkspaceUnavailableError,
)

from ._transport import Transport

_GONE = 256  # outside the range of an ordinary shell exit status
_PREVIEW = 65536


def _line(command: WorkspaceCommand, shell: bool, env: Mapping[str, str]) -> str:
    if isinstance(command, str):
        if not shell:
            raise TypeError("a string command requires shell=True")
        argv = ["/bin/sh", "-c", command]
    else:
        if shell:
            raise TypeError("an argv sequence requires shell=False")
        if not command:
            raise ValueError("command must not be empty")
        argv = list(command)
    exports = []
    for key, value in env.items():
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ValueError(f"invalid environment variable name: {key!r}")
        exports.append(f"export {key}={shlex.quote(value)}")
    line = "\n".join([*exports, "exec " + shlex.join(argv)])
    if "\0" in line:
        raise ValueError("commands and environment variables cannot contain NUL")
    return line


class _Job(asyncssh.SSHClientSession[bytes]):
    """Frame each pipe independently so inherited file descriptors cannot delay exit.

    The outer shell sends its PID, then the command output, then the exit status.
    Both control frames have a per-command nonce, independent of the process tag.
    The script goes over stdin, not into the login shell's argv.
    """

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.tag = "workspace_" + secrets.token_hex(16)
        self.marker = secrets.token_hex(16)
        self.frame = re.compile(rb"\x00" + self.marker.encode() + rb"(\d{10})\x00")
        self.done = asyncio.Event()
        self.channel: asyncssh.SSHClientChannel[bytes] | None = None
        self.buffers = [bytearray(), bytearray()]
        self.started = [False, False]
        self.status: list[int | None] = [None, None]
        self.pid: int | None = None
        self.overflow = False
        self._closed = False
        self._pending_open = False
        self._slot: asyncio.Semaphore | None = None
        self._release_timer: asyncio.TimerHandle | None = None

    def script(self, root: str, cwd: str, line: str) -> bytes:
        if "\0" in cwd or "\0" in root:
            raise ValueError("directories cannot contain NUL")
        # The wrapper stays alive to reap its child when the group gets TERM.
        # A subshell keeps command-specific exports away from the wrapper itself.
        frame = rf"\000{self.marker}%010d\000"
        return f"""{{
cd {shlex.quote(cwd)} || exit 1
trap ':' TERM
printf '{frame}' "$$"
printf '{frame}' "$$" >&2
(
{line}
)
rc=$?
[ -d {shlex.quote(root)} ] || rc={_GONE}
printf '{frame}' "$rc"
printf '{frame}' "$rc" >&2
exit 0
}} </dev/null
""".encode()

    async def open(self, conn: asyncssh.SSHClientConnection) -> asyncssh.SSHClientChannel[bytes]:
        # Cancelling create_session during SSH_MSG_CHANNEL_OPEN can orphan the
        # server's channel. Let negotiation finish and close late acknowledgments.
        # No user command is sent until this coroutine returns successfully.
        delays = iter((0.025, 0.075, 0.2))
        while True:
            try:
                return await self._open_once(conn)
            except asyncssh.ChannelOpenError as exc:
                # OpenSSH may acknowledge close before it reaps the session.
                # Only repeat a refused channel open, before sending the script.
                delay = next(delays, None)
                if (
                    delay is None
                    or conn.is_closed()
                    or self._closed
                    or exc.code not in (OPEN_CONNECT_FAILED, OPEN_RESOURCE_SHORTAGE)
                ):
                    raise
                await asyncio.sleep(delay)

    async def _open_once(self, conn: asyncssh.SSHClientConnection) -> asyncssh.SSHClientChannel[bytes]:
        opening = asyncio.create_task(
            conn.create_session(
                lambda: self,
                f"exec /bin/sh -s {self.tag}",
                encoding=None,
                request_pty=False,
            )
        )

        def discard(_: object) -> None:
            if not opening.cancelled() and opening.exception() is None:
                opening.result()[0].close()
            else:
                self._release_slot()

        try:
            channel, _ = await asyncio.shield(opening)
        except asyncio.CancelledError:
            self._pending_open = True
            opening.add_done_callback(discard)
            raise
        self.channel = channel
        return channel

    def finish(self, slots: asyncio.Semaphore) -> None:
        # Return completed output immediately, but retain the slot until
        # OpenSSH reclaims its channel. A stalled peer cannot tie it up forever.
        self._slot = slots
        if self._closed or (self.channel is None and not self._pending_open):
            self._release_slot()
            return
        self._release_timer = asyncio.get_running_loop().call_later(1, self._force_close)
        if self.channel is not None and None in self.status:
            self.channel.close()

    def _force_close(self) -> None:
        if self.channel is not None:
            self.channel.close()
        self._release_slot()

    def _release_slot(self) -> None:
        if self._release_timer is not None:
            self._release_timer.cancel()
            self._release_timer = None
        if self._slot is not None:
            self._slot.release()
            self._slot = None

    def connection_lost(self, exc: Exception | None) -> None:
        self._closed = True
        self._release_slot()
        self.done.set()

    def data_received(self, data: bytes, datatype: int | None) -> None:
        i = int(datatype is not None)
        if self.done.is_set() or self.status[i] is not None:
            return
        buf = self.buffers[i]
        # Only the last frame-width of the previous packet can contain a split frame.
        offset = max(0, len(buf) - 44)
        buf.extend(data)
        if not self.started[i]:
            header = self.frame.search(buf, offset)
            if not header:
                del buf[:-44]  # discard login banners
                return
            self.pid = int(header[1])
            self.started[i] = True
            del buf[: header.end()]
            offset = 0
        footer = self.frame.search(buf, offset)
        if footer:
            self.status[i] = int(footer[1])
            del buf[footer.start() :]
        # Do not charge partial control frames against the user output budget.
        total = 0
        for j, output in enumerate(self.buffers):
            if self.started[j]:
                size = len(output)
                if self.status[j] is None:
                    pos = output.rfind(b"\0", max(0, size - 43))
                    if pos >= 0:
                        size = pos
                total += size
        self.overflow = total > self.limit
        if self.overflow or None not in self.status:
            self.done.set()

    def output(self, cap: int | None = None) -> dict[str, str]:
        return {
            key: buf[:cap].decode(errors="replace") if ready else ""
            for key, buf, ready in zip(("stdout", "stderr"), self.buffers, self.started, strict=True)
        }

    async def stop(self, conn: asyncssh.SSHClientConnection) -> None:
        # OpenSSH establishes a new session/process group per non-PTY command.
        # Ask it to signal that group. Some servers ignore SSH signal requests,
        # so also target the tagged leader over a separate channel on Linux.
        if self.channel is None or None not in self.status:
            return
        with suppress(asyncssh.Error, OSError), anyio.move_on_after(2, shield=True):
            self.channel.terminate()
            if not self.done.is_set():
                with anyio.move_on_after(0.1):
                    await self.done.wait()
            if None not in self.status or self.pid is None or self.pid <= 1:
                return
            stop = f"""PATH=/usr/bin:/bin
alive() {{ grep -qF {self.tag} /proc/{self.pid}/cmdline 2>/dev/null; }}
alive || exit 0
kill -TERM -{self.pid} 2>/dev/null
sleep 0.2
alive && kill -KILL -{self.pid} 2>/dev/null
"""
            await conn.run("/bin/sh -s", input=stop.encode(), encoding=None, request_pty=False)


class CommandMixin(Transport):
    """Run commands without opening a new TCP connection or invoking a local shell."""

    async def run(
        self,
        command: WorkspaceCommand,
        *,
        shell: bool = False,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> CommandResult:
        return await self._execute(command, None, shell, env, timeout)

    async def run_in_directory(
        self,
        command: WorkspaceCommand,
        *,
        cwd: str,
        shell: bool = False,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> CommandResult:
        return await self._execute(command, cwd, shell, env, timeout)

    async def _execute(
        self,
        command: WorkspaceCommand,
        cwd: str | None,
        shell: bool,
        env: Mapping[str, str] | None,
        timeout: float | None,
    ) -> CommandResult:
        timeout = self.command_timeout if timeout is None else timeout
        if timeout is not None and (
            not isinstance(timeout, (int, float)) or timeout <= 0 or not math.isfinite(timeout)
        ):
            raise ValueError("timeout must be a positive finite number or None")
        line = _line(command, shell, {**self.env, **(env or {})})
        job = _Job(self.output_limit)
        conn: asyncssh.SSHClientConnection | None = None
        acquired = False
        try:
            async with asyncio.timeout(timeout):
                await self._command_slots.acquire()
                acquired = True
                root = await self.working_dir()
                conn = await self._get_connection()
                channel = await job.open(conn)
                channel.write(job.script(root, cwd or root, line))
                channel.write_eof()
                await job.done.wait()
                if job.overflow:
                    raise WorkspaceOutputLimitError(
                        "SSH command exceeded the combined stdout/stderr byte limit",
                        limit=job.limit,
                        **job.output(min(job.limit, _PREVIEW)),
                    )
                code, other = job.status
                if code is None or code != other or code == _GONE:
                    raise WorkspaceUnavailableError(
                        "SSH command interrupted or workspace directory unavailable"
                    )
                return CommandResult(exit_code=code, **job.output())
        except (asyncio.CancelledError, TimeoutError, WorkspaceOutputLimitError) as exc:
            if conn is not None:
                await job.stop(conn)
            if isinstance(exc, TimeoutError):
                raise WorkspaceTimeoutError("SSH command timed out", **job.output()) from exc
            raise
        except (asyncssh.Error, OSError) as exc:
            raise WorkspaceUnavailableError("SSH command channel unavailable") from exc
        finally:
            if acquired:
                job.finish(self._command_slots)
