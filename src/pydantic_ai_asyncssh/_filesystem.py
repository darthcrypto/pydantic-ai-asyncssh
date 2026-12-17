"""Pydantic workspace file operations on one persistent POSIX SFTP subsystem.

Like other path-based SFTP implementations this is not a sandbox. Use a
dedicated remote account/container to enforce the boundary. Do not mutate
directory symlinks concurrently with a recursive operation.
"""

from __future__ import annotations

import asyncio
import errno
import posixpath
import secrets
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import anyio
import asyncssh
from asyncssh.constants import FILEXFER_TYPE_DIRECTORY as DIRECTORY
from asyncssh.constants import FILEXFER_TYPE_REGULAR as REGULAR
from asyncssh.constants import FILEXFER_TYPE_SYMLINK as SYMLINK
from asyncssh.constants import FILEXFER_TYPE_UNKNOWN as UNKNOWN
from pydantic_ai.workspaces import (
    FileEntry,
    WorkspaceOutputLimitError,
    WorkspaceTimeoutError,
    WorkspaceUnavailableError,
)

from ._transport import Transport

_MISSING = (asyncssh.SFTPNoSuchFile, asyncssh.SFTPNoSuchPath)
_DISCONNECTED = (
    asyncssh.SFTPNoConnection,
    asyncssh.SFTPConnectionLost,
    asyncssh.ConnectionLost,
)


def _absolute(path: str) -> str:
    if not path.startswith("/") or "\x00" in path:
        raise ValueError("Expected an absolute POSIX path without NUL bytes")
    return "/" + path.lstrip("/")


def _entry(path: str, attrs: asyncssh.SFTPAttrs) -> FileEntry:
    return FileEntry(
        name=posixpath.basename(path),
        path=path,
        is_dir=attrs.type == DIRECTORY,
        size=attrs.size if attrs.type == REGULAR else None,
    )


def _child(parent: str, name: str | bytes) -> str:
    if not isinstance(name, str) or name in ("", ".", "..") or "/" in name or "\x00" in name:
        raise OSError("SFTP server returned an invalid directory entry")
    return posixpath.join(parent, name)


async def _canonical(sftp: asyncssh.SFTPClient, path: str) -> str:
    """Fast path for existing files. Resolve dangling links and missing names manually."""
    try:
        return _absolute(await sftp.realpath(path))
    except _MISSING:
        pass
    # A v3 REALPATH may require the final target to exist. It is unsafe
    # to just append a missing leaf: that leaf can itself be a symlink.
    pending = deque(path.split("/"))
    resolved = "/"
    links = 0
    while pending:
        part = pending.popleft()
        if part in ("", "."):
            continue
        if part == "..":
            resolved = posixpath.dirname(resolved)
            continue
        child = posixpath.join(resolved, part)
        try:
            attrs = await sftp.lstat(child)
        except _MISSING:
            resolved = child
            continue
        if attrs.type != SYMLINK:
            resolved = child
            continue
        links += 1
        if links > 40:
            raise OSError(errno.ELOOP, "Too many symbolic links", path)
        target = await sftp.readlink(child)
        if target.startswith("/"):
            resolved = "/"
        pending.extendleft(reversed(target.split("/")))
    return resolved


async def _mkdirs(sftp: asyncssh.SFTPClient, path: str, *, parent: bool = False) -> None:
    """Create missing components and disambiguate v3's generic FAILURE replies."""
    missing = []
    current = path
    while True:
        try:
            attrs = await sftp.stat(current)
        except _MISSING:
            if current == "/":
                raise
            missing.append(current)
            current = posixpath.dirname(current)
        else:
            if attrs.type != DIRECTORY:
                if parent or current != path:
                    raise NotADirectoryError(current)
                raise FileExistsError(current)
            break
    for directory in reversed(missing):
        try:
            await sftp.mkdir(directory)
        except (asyncssh.SFTPFailure, asyncssh.SFTPFileAlreadyExists) as exc:
            # A concurrent creator may have won. Do not mask unrelated failures.
            try:
                attrs = await sftp.stat(directory)
            except _MISSING:
                raise exc from None
            if attrs.type != DIRECTORY:
                if parent or directory != path:
                    raise NotADirectoryError(directory) from exc
                raise FileExistsError(directory) from exc


async def _stage_write(sftp: asyncssh.SFTPClient, path: str, data: bytes, mode: int | None) -> None:
    """Publish with one POSIX rename. No delete-before-rename fallback."""
    parent = posixpath.dirname(path)
    tmp = posixpath.join(parent, ".pydantic-ai-" + secrets.token_hex(16) + ".tmp")
    attrs = asyncssh.SFTPAttrs(permissions=0o600)
    try:
        handle = await sftp.open(tmp, "xb", attrs=attrs)
    except _MISSING:
        await _mkdirs(sftp, parent, parent=True)
        handle = await sftp.open(tmp, "xb", attrs=attrs)
    try:
        async with handle:
            if data and await handle.write(data) != len(data):
                raise OSError(errno.EIO, "Incomplete SFTP write", path)
            if mode is not None:
                await handle.chmod(mode)
        await sftp.posix_rename(tmp, path)
    except BaseException:
        # A transport failure can leave an orphan. Cleanup must not obscure
        # the original exception or remove a file we did not create.
        with suppress(Exception):
            async with asyncio.timeout(1):
                await sftp.remove(tmp)
        raise


class FilesystemMixin(Transport):
    """Native SupportsFilesystem and SupportsRealpath for an AsyncSSH transport."""

    @asynccontextmanager
    async def _operation(self, path: str) -> AsyncIterator[asyncssh.SFTPClient]:
        _absolute(path)
        try:
            # Level cancellation also bounds a stalled handle close or directory
            # iterator cleanup if an operation is cancelled mid-transfer.
            with anyio.fail_after(self.io_timeout):
                yield await self._get_sftp()
        except WorkspaceTimeoutError:
            raise
        except TimeoutError as exc:
            raise WorkspaceTimeoutError(f"SFTP operation timed out for {path!r}") from exc
        except _MISSING as exc:
            raise FileNotFoundError(errno.ENOENT, str(exc), path) from exc
        except (asyncssh.SFTPPermissionDenied, asyncssh.SFTPWriteProtect) as exc:
            raise PermissionError(errno.EACCES, str(exc), path) from exc
        except asyncssh.SFTPNotADirectory as exc:
            raise NotADirectoryError(errno.ENOTDIR, str(exc), path) from exc
        except asyncssh.SFTPFileIsADirectory as exc:
            raise IsADirectoryError(errno.EISDIR, str(exc), path) from exc
        except asyncssh.SFTPFileAlreadyExists as exc:
            raise FileExistsError(errno.EEXIST, str(exc), path) from exc
        except asyncssh.SFTPNoSpaceOnFilesystem as exc:
            raise OSError(errno.ENOSPC, str(exc), path) from exc
        except asyncssh.SFTPDirNotEmpty as exc:
            raise OSError(errno.ENOTEMPTY, str(exc), path) from exc
        except asyncssh.SFTPLinkLoop as exc:
            raise OSError(errno.ELOOP, str(exc), path) from exc
        except _DISCONNECTED as exc:
            raise WorkspaceUnavailableError(f"SFTP connection lost during operation on {path!r}") from exc
        except asyncssh.SFTPError as exc:
            raise OSError(errno.EIO, str(exc), path) from exc

    def _check_size(self, size: int) -> None:
        limit = self.max_file_bytes
        if limit is not None and size > limit:
            raise WorkspaceOutputLimitError(f"File exceeds the {limit}-byte transfer limit", limit=limit)

    async def realpath(self, path: str) -> str:
        async with self._operation(path) as sftp:
            return await _canonical(sftp, path)

    async def read_bytes(self, path: str) -> bytes:
        async with self._operation(path) as sftp:
            attrs = await sftp.stat(path)
            if attrs.type == DIRECTORY:
                raise IsADirectoryError(path)
            if attrs.type != REGULAR or attrs.size is None:
                raise OSError(errno.EINVAL, "Expected a regular file of known size", path)
            self._check_size(attrs.size)
            async with sftp.open(path, "rb") as handle:
                # Explicit bounds let AsyncSSH pipeline reads without another fstat.
                data: bytes = await handle.read(attrs.size) if attrs.size else b""
            if len(data) != attrs.size:
                raise OSError(errno.EIO, "File changed during SFTP read", path)
            return data

    async def write_bytes(self, path: str, data: bytes) -> None:
        self._check_size(len(data))
        async with self._operation(path) as sftp:
            try:
                attrs = await sftp.lstat(path)
            except _MISSING:
                attrs = None
            if attrs is not None and attrs.type == SYMLINK:
                path = await _canonical(sftp, path)
                try:
                    attrs = await sftp.lstat(path)
                except _MISSING:
                    attrs = None
            mode = None
            if attrs is not None:
                if attrs.type == DIRECTORY:
                    raise IsADirectoryError(path)
                if attrs.type != REGULAR or attrs.permissions is None:
                    raise OSError(errno.EINVAL, "Expected a regular file with mode bits", path)
                # Directory rename permission alone must not allow replacement
                # of an unreadable or read-only file. Do not truncate the old data.
                async with sftp.open(path, "r+b"):
                    pass
                mode = attrs.permissions & 0o777
            await _stage_write(sftp, path, data, mode)

    async def stat(self, path: str) -> FileEntry:
        async with self._operation(path) as sftp:
            return _entry(path, await sftp.stat(path))

    async def exists(self, path: str) -> bool:
        async with self._operation(path) as sftp:
            try:
                await sftp.stat(path)
            except (*_MISSING, asyncssh.SFTPNotADirectory):
                return False
            return True

    async def make_dir(self, path: str) -> None:
        async with self._operation(path) as sftp:
            await _mkdirs(sftp, _absolute(path))

    async def list_dir(self, path: str) -> list[FileEntry]:
        async with self._operation(path) as sftp:
            if (await sftp.stat(path)).type != DIRECTORY:
                raise NotADirectoryError(path)
            entries = []
            async for item in sftp.scandir(path):
                if item.filename in (".", ".."):
                    continue
                child = _child(path, item.filename)
                attrs = item.attrs
                if attrs.type in (SYMLINK, UNKNOWN):
                    # A broken or looping link is still a directory entry.
                    try:
                        attrs = await sftp.stat(child)
                    except (*_MISSING, asyncssh.SFTPLinkLoop, asyncssh.SFTPFailure):
                        pass
                entries.append(_entry(child, attrs))
            return sorted(entries, key=lambda entry: entry.name)

    async def remove(self, path: str) -> None:
        async with self._operation(path) as sftp:
            root = await self.working_dir()
            path = _absolute(path).rstrip("/")
            if posixpath.basename(path) in ("", ".", ".."):
                raise ValueError("Refusing to remove a root or relative directory marker")
            # Canonicalize the parent only. A final symlink must itself be unlinked.
            parent = await _canonical(sftp, posixpath.dirname(path))
            target = posixpath.join(parent, posixpath.basename(path))
            if posixpath.commonpath([root, target]) == target:
                raise ValueError("Cannot remove the workspace directory or an ancestor")
            # Iterative postorder keeps the number of open handles bounded.
            stack = [(target, False)]
            while stack:
                current, visited = stack.pop()
                if visited:
                    await sftp.rmdir(current)
                elif (await sftp.lstat(current)).type != DIRECTORY:
                    await sftp.remove(current)
                else:
                    stack.append((current, True))
                    async for entry in sftp.scandir(current):
                        if entry.filename not in (".", ".."):
                            stack.append((_child(current, entry.filename), False))
