"""Pydantic AI workspace provider with per-run connection ownership."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import KW_ONLY, dataclass, field
from pathlib import Path
from typing import Any

from pydantic_ai.capabilities import AbstractCapability, WrapRunHandler
from pydantic_ai.messages import Authority
from pydantic_ai.run import AgentRunResult
from pydantic_ai.tools import AgentDepsT, RunContext
from pydantic_ai.workspaces import (
    AuthorityWorkspace,
    ReadOnlyWorkspace,
    Workspace,
    WorkspaceBackend,
    WorkspaceRef,
)

from ._backend import AsyncSSHWorkspaceBackend
from ._transport import Key


@dataclass
class AsyncSSHWorkspace(AbstractCapability[AgentDepsT]):
    """Create one lazy SSH/SFTP backend per agent run, using a trusted destination.

    This provider adds no tools. Select Shell and/or FileSystem separately.
    Policy options apply to the workspace returned to the agent. Explicitly
    supplied backends remain the caller's responsibility.
    """

    host: str
    _: KW_ONLY
    port: int = 22
    username: str | None = None
    working_dir: str | None = None
    known_hosts: str | Path = "~/.ssh/known_hosts"
    client_keys: Sequence[Key] | None = field(default=None, repr=False)
    config: str | Path | None = None
    env: Mapping[str, str] | None = field(default=None, repr=False)
    connect_timeout: float = 20
    command_timeout: float | None = None
    io_timeout: float | None = 120
    output_limit: int = 10 * 1024**2
    max_file_bytes: int | None = 128 * 1024**2
    max_commands: int = 8
    keepalive_interval: float = 30
    instance_id: str | None = None
    read_only: bool = False
    authority: Authority = "none"
    path_authority: Mapping[str, Authority] | None = None
    id: str | None = "asyncssh_workspace"

    def __post_init__(self) -> None:
        if self.defer_loading:
            raise ValueError("Workspace selection happens before deferred capabilities load")
        levels = {"none", "user", "operator"}
        if self.authority not in levels:
            raise ValueError("Invalid workspace authority")
        for path, value in (self.path_authority or {}).items():
            if not path or path.startswith("~") or "\x00" in path or value not in levels:
                raise ValueError("Invalid workspace path authority")
        self._configured()  # Validate locally. No sockets or key reads.

    def _configured(self) -> AsyncSSHWorkspaceBackend:
        return AsyncSSHWorkspaceBackend(
            self.host,
            port=self.port,
            username=self.username,
            working_dir=self.working_dir,
            known_hosts=self.known_hosts,
            client_keys=self.client_keys,
            config=self.config,
            env=self.env,
            connect_timeout=self.connect_timeout,
            command_timeout=self.command_timeout,
            io_timeout=self.io_timeout,
            output_limit=self.output_limit,
            max_file_bytes=self.max_file_bytes,
            max_commands=self.max_commands,
            keepalive_interval=self.keepalive_interval,
            instance_id=self.instance_id,
        )

    def backend(self, ref: WorkspaceRef) -> AsyncSSHWorkspaceBackend:
        """Open a caller-owned raw backend lazily. Only configured references are accepted."""
        return self._configured().attach(ref)

    @classmethod
    def combine(
        cls, capabilities: Sequence[AbstractCapability[AgentDepsT]]
    ) -> AbstractCapability[AgentDepsT]:
        return capabilities[-1]

    def get_workspace(
        self, ctx: RunContext[AgentDepsT], *, ref: WorkspaceRef | None
    ) -> WorkspaceBackend | None:
        backend = self._configured()
        if ref is not None:
            if not backend.matches_ref(ref):
                return None
            backend.attach(ref)
        backend._owner = (id(self), ctx.run_id)
        workspace: Workspace = Workspace(backend)
        if self.read_only:
            workspace = ReadOnlyWorkspace(workspace)
        if self.authority != "operator" or self.path_authority:
            workspace = AuthorityWorkspace(
                workspace, authority=self.authority, path_authority=self.path_authority
            )
        return workspace

    async def wrap_run(self, ctx: RunContext[AgentDepsT], *, handler: WrapRunHandler) -> AgentRunResult[Any]:
        try:
            return await handler()
        finally:
            backend = ctx.workspace.backend
            if isinstance(backend, AsyncSSHWorkspaceBackend) and backend._owner == (id(self), ctx.run_id):
                await backend.aclose()
