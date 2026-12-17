"""Exercise the public capability through real Pydantic AI agent runs without an API key."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest
from pydantic_ai import Agent, RunContext
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import FunctionModel
from pydantic_ai.models.test import TestModel as LocalModel
from pydantic_ai.workspaces import WorkspaceReadOnlyError, WorkspaceRef
from pydantic_ai_harness import FileSystem, Shell

from pydantic_ai_asyncssh import AsyncSSHWorkspace

pytestmark = pytest.mark.anyio


def test_validation_redaction_and_references():
    cap = AsyncSSHWorkspace("box", client_keys=["private-path"], env={"VALUE": "redact-me"})
    assert "redact-me" not in repr(cap) and "private-path" not in repr(cap)
    assert cap.get_workspace(None, ref=WorkspaceRef(provider="other", id="123")) is None
    with pytest.raises(ValueError):
        cap.backend(WorkspaceRef(provider="asyncssh", id="arbitrary"))
    for kwargs in (
        dict(defer_loading=True),
        dict(authority="bogus"),
        dict(path_authority={"~/file": "user"}),
    ):
        with pytest.raises(ValueError):
            replace(cap, **kwargs)


@pytest.mark.integration
async def test_agent_owns_only_its_own_backend(target, sandbox, live_backend):
    cap = AsyncSSHWorkspace(**target, working_dir=sandbox, instance_id="demo")
    agent = Agent(LocalModel(), capabilities=[cap])
    seen = []

    @agent.tool
    async def probe(ctx: RunContext[None]) -> str:
        seen.append(ctx.workspace.backend)
        return (await ctx.workspace.run(["pwd"])).stdout

    first = await agent.run("probe")
    assert sandbox in first.output
    assert seen[0].closed
    ref = seen[0].ref
    assert ref and any(getattr(m, "workspace_ref", None) == ref for m in first.all_messages())
    await agent.run("probe again", workspace=ref)
    assert seen[1] is not seen[0] and seen[1].closed and seen[1].ref == ref
    async with cap.backend(ref) as attached:
        assert await attached.working_dir() == sandbox
    with pytest.raises(ValueError):
        replace(cap, instance_id="second").backend(ref)
    await agent.run("caller owns backend", workspace=live_backend)
    assert seen[-1] is live_backend and not live_backend.closed


@pytest.mark.integration
async def test_agent_read_only_and_authority(target, sandbox):
    cap = AsyncSSHWorkspace(**target, working_dir=sandbox, read_only=True, path_authority={"trusted": "user"})
    agent = Agent(LocalModel(), capabilities=[cap])
    seen = []

    @agent.tool
    async def probe(ctx: RunContext[None]) -> str:
        w = ctx.workspace
        seen.append(w.backend)
        assert w.read_only and w.authority == "none"
        assert await w.authority_of("trusted") == "user"
        with pytest.raises(WorkspaceReadOnlyError):
            await w.run(["true"])
        with pytest.raises(WorkspaceReadOnlyError):
            await w.write_bytes("test", b"denied")
        return await w.working_dir()

    assert sandbox in (await agent.run("probe")).output
    assert seen[0].closed


@pytest.mark.integration
@pytest.mark.parametrize("cancel", [False, True])
async def test_teardown_on_error_or_cancel(target, sandbox, cancel):
    cap = AsyncSSHWorkspace(**target, working_dir=sandbox)
    agent = Agent(LocalModel(), capabilities=[cap])
    ready = asyncio.Event()
    seen = []

    @agent.tool
    async def probe(ctx: RunContext[None]) -> str:
        await ctx.workspace.working_dir()
        seen.append(ctx.workspace.backend)
        ready.set()
        if cancel:
            await asyncio.Event().wait()
        raise RuntimeError("expected failure")

    task = asyncio.create_task(agent.run("probe"))
    await asyncio.wait_for(ready.wait(), timeout=10)
    if cancel:
        task.cancel()
    with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
        await task
    assert seen[0].closed


@pytest.mark.integration
async def test_actual_harness_shell_and_filesystem(target, sandbox):
    requests = [
        ("write_file", {"path": "payload.txt", "content": "file-body\n"}),
        ("run_command", {"command": "cat payload.txt"}),
        ("read_file", {"path": "payload.txt", "limit": 1}),
    ]
    responses = []

    async def driver(messages, info):
        if len(requests) < 3:
            result = messages[-1].parts[-1]
            assert isinstance(result, ToolReturnPart), result
            responses.append(str(result.content))
        if requests:
            return ModelResponse(parts=[ToolCallPart(*requests.pop(0))])
        return ModelResponse(parts=[TextPart("done")])

    cap = AsyncSSHWorkspace(**target, working_dir=sandbox)
    agent = Agent(FunctionModel(driver), capabilities=[cap, Shell(), FileSystem()])
    assert (await agent.run("verify shared filesystem")).output == "done"
    assert len(responses) == 3 and all("file-body" in r for r in responses[1:])
