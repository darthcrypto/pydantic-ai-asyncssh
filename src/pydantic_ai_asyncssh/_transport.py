"""One lazily opened SSH connection and SFTP session per backend."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import posixpath
import re
from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import anyio
import asyncssh
from asyncssh.constants import FILEXFER_TYPE_DIRECTORY
from pydantic_ai.workspaces import WorkspaceRef, WorkspaceTimeoutError, WorkspaceUnavailableError

Key = str | Path | asyncssh.SSHKey


def _duration(name: str, value: float | None) -> None:
    if value is not None and (isinstance(value, bool) or not math.isfinite(value) or value <= 0):
        raise ValueError(f"{name} must be positive and finite")


class Transport:
    """Lifecycle and connection management. Each object belongs to one asyncio event loop."""

    def __init__(
        self,
        host: str,
        *,
        port: int = 22,
        username: str | None = None,
        working_dir: str | None = None,
        known_hosts: str | Path = "~/.ssh/known_hosts",
        client_keys: Sequence[Key] | None = None,
        config: str | Path | None = None,
        env: Mapping[str, str] | None = None,
        connect_timeout: float = 20,
        command_timeout: float | None = None,
        io_timeout: float | None = 120,
        output_limit: int = 10 * 1024**2,
        max_file_bytes: int | None = 128 * 1024**2,
        max_commands: int = 8,
        keepalive_interval: float = 30,
        instance_id: str | None = None,
    ) -> None:
        if not host or host.startswith("-") or re.search(r"[\s/@\x00]", host):
            raise ValueError("Use a hostname or IP address and pass username separately")
        if not isinstance(port, int) or isinstance(port, bool) or not 0 < port < 65536:
            raise ValueError("Invalid SSH port")
        if username is not None and (not username or "\x00" in username):
            raise ValueError("Invalid SSH username")
        if working_dir is not None and (not working_dir or "\x00" in working_dir):
            raise ValueError("Invalid working directory")
        if not isinstance(known_hosts, (str, Path)) or not str(known_hosts).strip():
            raise ValueError("A trusted known_hosts file is required")
        if client_keys is not None and (isinstance(client_keys, (str, bytes)) or not client_keys):
            raise ValueError("client_keys must be a non-empty sequence of keys or paths")
        for k, v in (env or {}).items():
            if not re.fullmatch("[a-zA-Z_][a-zA-Z0-9_]*", k) or "\x00" in v:
                raise ValueError("Invalid environment variable")
        for name, limit in (
            ("max_commands", max_commands),
            ("output_limit", output_limit),
            ("max_file_bytes", max_file_bytes),
        ):
            if limit is None and name == "max_file_bytes":
                continue
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
                raise ValueError(f"{name} must be a positive integer")
        if connect_timeout is None or not math.isfinite(keepalive_interval) or keepalive_interval < 0:
            raise ValueError("Invalid connection timing")
        for name, duration in (
            ("connect_timeout", connect_timeout),
            ("command_timeout", command_timeout),
            ("io_timeout", io_timeout),
        ):
            _duration(name, duration)
        options: dict[str, Any] = dict(
            host=host,
            port=port,
            config=Path(config).expanduser() if config else None,
            known_hosts=str(Path(known_hosts).expanduser().absolute()),
            agent_forwarding=False,
            keepalive_interval=keepalive_interval,
            keepalive_count_max=3,
            connect_timeout=connect_timeout,
            encoding=None,
        )
        if username is not None:
            options["username"] = username
        if client_keys is not None:
            options["client_keys"] = [
                str(Path(x).expanduser().absolute()) if isinstance(x, (str, Path)) else x for x in client_keys
            ]
            options["agent_path"] = None
        self._options = options
        self.env = dict(env or {})
        self.connect_timeout = connect_timeout
        self.command_timeout = command_timeout
        self.io_timeout = io_timeout
        self.output_limit = output_limit
        self.max_file_bytes = max_file_bytes
        self._command_slots = asyncio.Semaphore(max_commands)
        self._lock = asyncio.Lock()
        self._cwd = working_dir or "."
        self._resolved: str | None = None
        self._conn: asyncssh.SSHClientConnection | None = None
        self._sftp: asyncssh.SFTPClient | None = None
        self._sftp_closed: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False
        self._owner: object | None = None
        self._attached = False
        identity = json.dumps([host, port, username, self._cwd, instance_id], separators=(",", ":"))
        self._ref = WorkspaceRef(provider="asyncssh", id=hashlib.sha256(identity.encode()).hexdigest())

    @property
    def ref(self) -> WorkspaceRef | None:
        """A non-secret locator. A reference can only match the configured destination."""
        return self._ref if self._attached or self._resolved is not None else None

    def matches_ref(self, ref: WorkspaceRef) -> bool:
        """Check a saved locator without trusting it as connection configuration."""
        return ref == self._ref

    def attach(self, ref: WorkspaceRef) -> Self:
        """Recognize a configured ref immediately, without connecting or changing destination."""
        if not self.matches_ref(ref):
            raise ValueError("The reference does not match this SSH workspace")
        self._attached = True
        return self

    @property
    def closed(self) -> bool:
        return self._closed

    def _check_loop(self) -> None:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        if self._loop is not loop:
            raise RuntimeError("An AsyncSSH workspace cannot be shared across event loops")
        if self._closed:
            raise WorkspaceUnavailableError("AsyncSSH workspace is closed")

    async def _ensure(self) -> None:
        """Reconnect for a new operation only. Never replay a command or a write."""
        self._check_loop()
        async with self._lock:
            self._check_loop()
            if (
                self._conn is not None
                and not self._conn.is_closed()
                and self._sftp_closed
                and not self._sftp_closed.done()
            ):
                return
            await self._disconnect()
            conn: asyncssh.SSHClientConnection | None = None
            try:
                async with asyncio.timeout(self.connect_timeout):
                    conn = await asyncssh.connect(**self._options)
                    client = await conn.start_sftp_client()
                    directory = await client.realpath(self._cwd)
                    if (
                        not posixpath.isabs(directory)
                        or posixpath.normpath(directory) != directory
                        or (await client.stat(directory)).type != FILEXFER_TYPE_DIRECTORY
                        or (self._resolved is not None and directory != self._resolved)
                    ):
                        raise WorkspaceUnavailableError("Remote working directory is missing or changed")
                self._check_loop()
                self._resolved = directory
                self._sftp = client
                self._conn = conn
                self._sftp_closed = asyncio.create_task(client.wait_closed())
                conn = None
            except TimeoutError as exc:
                raise WorkspaceTimeoutError("Timed out while opening SSH workspace") from exc
            except (OSError, asyncssh.Error) as exc:
                raise WorkspaceUnavailableError(
                    f"Could not open SSH/SFTP workspace ({type(exc).__name__})"
                ) from exc
            finally:
                if conn is not None:
                    conn.abort()

    async def working_dir(self) -> str:
        await self._ensure()
        assert self._resolved is not None
        return self._resolved

    async def _get_connection(self) -> asyncssh.SSHClientConnection:
        await self._ensure()
        assert self._conn is not None
        return self._conn

    async def _get_sftp(self) -> asyncssh.SFTPClient:
        await self._ensure()
        assert self._sftp is not None
        return self._sftp

    async def _disconnect(self) -> None:
        conn, self._conn = self._conn, None
        watcher, self._sftp_closed = self._sftp_closed, None
        self._sftp = None
        if conn is None:
            return
        try:
            conn.close()
            with anyio.move_on_after(3, shield=True), suppress(asyncssh.Error, OSError):
                await conn.wait_closed()
        finally:
            if not conn.is_closed():
                conn.abort()
            if watcher:
                watcher.cancel()
                with anyio.CancelScope(shield=True):
                    await asyncio.gather(watcher, return_exceptions=True)

    async def aclose(self) -> None:
        """Close channels and connection. Idempotent and terminal, including after cancellation."""
        if self._closed:
            return
        self._check_loop()
        self._closed = True
        with anyio.CancelScope(shield=True):
            async with self._lock:
                await self._disconnect()

    async def __aenter__(self) -> Self:
        await self._ensure()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.aclose()
