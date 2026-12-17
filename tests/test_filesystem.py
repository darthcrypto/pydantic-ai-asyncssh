"""Native SFTP behavior outside the upstream conformance suite."""

from __future__ import annotations

import asyncio
import posixpath
from unittest.mock import AsyncMock

import asyncssh
import pytest
from asyncssh.constants import FILEXFER_TYPE_SYMLINK
from pydantic_ai.workspaces import WorkspaceOutputLimitError, WorkspaceTimeoutError

from pydantic_ai_asyncssh._filesystem import FilesystemMixin, _canonical, _child

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("name", ["", ".", "..", "/", "../sibling", "a/b", "a\0b"])
def test_reject_untrusted_directory_entries(name: str) -> None:
    with pytest.raises(OSError):
        _child("/test", name)


async def test_fallback_canonicalizes_relative_link_before_dotdot() -> None:
    sftp = AsyncMock(spec=asyncssh.SFTPClient)
    sftp.realpath.side_effect = asyncssh.SFTPNoSuchFile("missing")
    sftp.lstat.side_effect = [
        asyncssh.SFTPAttrs(type=FILEXFER_TYPE_SYMLINK),
        asyncssh.SFTPNoSuchFile("new tree"),
        asyncssh.SFTPNoSuchFile("new tree"),
        asyncssh.SFTPNoSuchFile("new tree"),
    ]
    sftp.readlink.return_value = "target/sub"
    assert await _canonical(sftp, "/link/../new") == "/target/new"


async def test_fallback_bounds_link_cycles() -> None:
    sftp = AsyncMock(spec=asyncssh.SFTPClient)
    sftp.realpath.side_effect = asyncssh.SFTPNoSuchFile("missing")
    sftp.lstat.return_value = asyncssh.SFTPAttrs(type=FILEXFER_TYPE_SYMLINK)
    sftp.readlink.return_value = "loop"
    with pytest.raises(OSError, match="Too many symbolic links"):
        await _canonical(sftp, "/loop/missing")


@pytest.mark.integration
async def test_native_io_round_trips_without_shell(
    backend: FilesystemMixin, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = await backend.working_dir()
    directory = posixpath.join(root, "native", "with spaces")
    path = posixpath.join(directory, "name'with;specials")
    data = bytes(range(256)) * 1025

    async def no_shell(*args: object, **kwargs: object) -> None:
        pytest.fail("Native file operations should never call run()")

    monkeypatch.setattr(backend, "run", no_shell)
    await backend.write_bytes(path, data)
    assert await backend.read_bytes(path) == data
    assert (await backend.stat(path)).size == len(data)
    assert [entry.path for entry in await backend.list_dir(directory)] == [path]
    await backend.write_bytes(path, b"")
    assert await backend.read_bytes(path) == b""
    await backend.remove(directory)
    assert not await backend.exists(path)


@pytest.mark.integration
async def test_write_through_dangling_link_and_preserve_mode(
    backend: FilesystemMixin,
) -> None:
    root = await backend.working_dir()
    sftp = await backend._get_sftp()
    link = posixpath.join(root, "dangling")
    target = posixpath.join(root, "nested", "actual")
    await sftp.symlink("nested/actual", link)
    assert await backend.realpath(link) == target
    await backend.write_bytes(link, b"first")
    assert await sftp.readlink(link) == "nested/actual"
    await sftp.chmod(target, 0o751)
    await backend.write_bytes(link, b"second")
    assert await backend.read_bytes(target) == b"second"
    mode = (await sftp.stat(target)).permissions
    assert mode is not None and mode & 0o777 == 0o751


@pytest.mark.integration
async def test_tree_removal_unlinks_without_following(backend: FilesystemMixin) -> None:
    root = await backend.working_dir()
    sftp = await backend._get_sftp()
    tree = posixpath.join(root, "tree")
    keep = posixpath.join(root, "sibling", "keep")
    await backend.write_bytes(keep, b"safe")
    await backend.make_dir(tree)
    await sftp.symlink("../sibling", posixpath.join(tree, "alias"))
    await sftp.symlink(".", posixpath.join(tree, "cycle"))
    await backend.remove(tree)
    assert not await backend.exists(tree)
    assert await backend.read_bytes(keep) == b"safe"


@pytest.mark.integration
async def test_remove_protects_working_dir_through_alias(
    backend: FilesystemMixin,
) -> None:
    root = await backend.working_dir()
    alias = posixpath.join(root, "parent")
    sftp = await backend._get_sftp()
    await sftp.symlink("..", alias)
    with pytest.raises(ValueError):
        await backend.remove(posixpath.join(alias, posixpath.basename(root)))
    await backend.remove(alias)
    assert await backend.exists(root)


@pytest.mark.integration
async def test_whole_file_cap_is_inclusive(backend: FilesystemMixin, monkeypatch: pytest.MonkeyPatch) -> None:
    root = await backend.working_dir()
    large = posixpath.join(root, "large")
    small = posixpath.join(root, "small")
    await backend.write_bytes(large, b"abcde")
    monkeypatch.setattr(backend, "max_file_bytes", 4)
    await backend.write_bytes(small, b"abcd")
    with pytest.raises(WorkspaceOutputLimitError) as error:
        await backend.read_bytes(large)
    assert error.value.limit == 4
    with pytest.raises(WorkspaceOutputLimitError):
        await backend.write_bytes(small, b"abcde")
    assert await backend.read_bytes(small) == b"abcd"


@pytest.mark.integration
async def test_failed_rename_keeps_original_and_cleans_staging_file(
    backend: FilesystemMixin, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = await backend.working_dir()
    path = posixpath.join(root, "existing")
    await backend.write_bytes(path, b"old")
    before = await backend.list_dir(root)

    async def deny(*args: object, **kwargs: object) -> None:
        raise asyncssh.SFTPPermissionDenied("rename denied")

    monkeypatch.setattr(asyncssh.SFTPClient, "posix_rename", deny)
    with pytest.raises(PermissionError):
        await backend.write_bytes(path, b"new")
    assert await backend.read_bytes(path) == b"old"
    assert await backend.list_dir(root) == before


async def test_timeout_includes_subsystem_acquisition(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = FilesystemMixin("fixture.invalid")

    async def unavailable() -> asyncssh.SFTPClient:
        await asyncio.sleep(5)
        raise AssertionError("Expected subsystem acquisition to time out")

    monkeypatch.setattr(backend, "io_timeout", 0.05)
    monkeypatch.setattr(backend, "_get_sftp", unavailable)
    with pytest.raises(WorkspaceTimeoutError):
        await backend.stat("/test")
