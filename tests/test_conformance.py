"""Upstream suite, including the optional recovery and destruction cases."""

import pytest
from pydantic_ai.workspaces.conformance import WorkspaceBackendSuite


@pytest.mark.integration
class TestAsyncSSHWorkspace(WorkspaceBackendSuite):
    @pytest.fixture
    def backend(self, live_backend):
        return live_backend

    @pytest.fixture
    def fresh_backend(self, factory):
        return factory

    @pytest.fixture
    def attach_backend(self, factory):
        def attach(ref):
            return factory().attach(ref)

        return attach

    @pytest.fixture
    def destroy_environment(self, control, sandbox):
        async def destroy(b):
            assert await b.working_dir() == sandbox
            await control.rmtree(sandbox)

        return destroy
