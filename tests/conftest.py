"""Real, unprivileged SSH tests. All cleanup is confined to fresh test directories."""

import os
import posixpath
import uuid
from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Any

import asyncssh
import pytest

from pydantic_ai_asyncssh import AsyncSSHWorkspaceBackend


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture(scope="session")
def target() -> dict[str, Any]:
    if not os.getenv("SSH_TEST_HOST"):
        pytest.skip("Set the SSH_TEST_* variables for a disposable OpenSSH target")
    return dict(
        host=os.environ["SSH_TEST_HOST"],
        port=int(os.getenv("SSH_TEST_PORT", "22")),
        username=os.environ["SSH_TEST_USER"],
        client_keys=[os.environ["SSH_TEST_KEY"]],
        known_hosts=os.environ["SSH_TEST_KNOWN_HOSTS"],
        config=None,
    )


@pytest.fixture(scope="session")
async def control(target: dict[str, Any]) -> AsyncIterator[asyncssh.SFTPClient]:
    async with asyncssh.connect(**target, agent_path=None) as c:
        result = await c.run("id -u", check=True)
        assert int(result.stdout.strip()) > 0, "Run tests with a disposable non-root user"
        async with c.start_sftp_client() as sftp:
            yield sftp


@pytest.fixture
async def sandbox(control: asyncssh.SFTPClient) -> AsyncIterator[str]:
    base = await control.realpath(os.getenv("SSH_TEST_ROOT", "."))
    root = posixpath.join(base, "ai-suite-" + uuid.uuid4().hex)
    await control.mkdir(root, asyncssh.SFTPAttrs(permissions=0o700))
    try:
        yield root
    finally:
        with suppress(asyncssh.SFTPNoSuchFile, asyncssh.SFTPNoSuchPath):
            if await control.exists(root):
                await control.rmtree(root)


@pytest.fixture
async def factory(target: dict[str, Any], sandbox: str):
    owned = []

    def create(**extra: Any):
        backend = AsyncSSHWorkspaceBackend(**{**target, "working_dir": sandbox, **extra})
        owned.append(backend)
        return backend

    try:
        yield create
    finally:
        for b in owned:
            await b.aclose()


@pytest.fixture
async def live_backend(factory):
    async with factory() as b:
        yield b


@pytest.fixture
def backend(live_backend):
    return live_backend
