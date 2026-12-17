# pydantic-ai-asyncssh

Run commands and work with files on an existing Linux host or container from a Pydantic AI agent. Each agent run opens one SSH connection on first use. Commands get independent execution channels, and file operations use native SFTP on the same connection.

This is an independent, experimental integration. The built-in OpenSSH workspace remains available and unchanged. See [Pydantic AI issue #18187](https://github.com/pydantic/pydantic-ai/issues/18187) for the upstream discussion.

## Install

Use Python 3.11 or newer. Install from this repository with the Harness extra for the agent tools.

```sh
git clone https://github.com/darthcrypto/pydantic-ai-asyncssh.git
cd pydantic-ai-asyncssh
python -m venv .venv
. .venv/bin/activate
python -m pip install '.[harness]'
```

For direct workspace access without Harness, run `python -m pip install .`. The tested versions are Pydantic AI Slim 2.81.0, Harness 0.81.0 and AsyncSSH 2.24.2.

## Connect an agent

Replace the example host, account, key path and working directory with your own. The working directory must already exist. Use a trusted host key in `~/.ssh/known_hosts`.

```python
from pydantic_ai import Agent
from pydantic_ai_harness import FileSystem, Shell

from pydantic_ai_asyncssh import AsyncSSHWorkspace

agent = Agent(
    capabilities=[
        AsyncSSHWorkspace(
            host="sandbox.example.org",
            username="runner",
            working_dir="/workspace",
            client_keys=["~/.ssh/runner_ed25519"],
            command_timeout=60,
        ),
        Shell(),
        FileSystem(),
    ]
)
```

Supply your model when calling `agent.run(..., model=...)`. The capability selects the workspace and closes its own connection when the run finishes. Choose `Shell()` and `FileSystem()` separately to control the tools exposed to the agent.

## Use the backend directly

This example needs no model. It prints the working directory and reads an existing UTF-8 file. Relative paths are resolved by `Workspace`.

```python
import asyncio

from pydantic_ai.workspaces import Workspace

from pydantic_ai_asyncssh import AsyncSSHWorkspaceBackend


async def main() -> None:
    async with AsyncSSHWorkspaceBackend(
        host="sandbox.example.org",
        username="runner",
        working_dir="/workspace",
        client_keys=["~/.ssh/runner_ed25519"],
    ) as backend:
        workspace = Workspace(backend)
        result = await workspace.run(["pwd"])
        if result.exit_code:
            raise RuntimeError(result.stderr)
        print(result.stdout.strip())
        print(await workspace.read_text("README.md"))


if __name__ == "__main__":
    asyncio.run(main())
```

Use one backend per asyncio event loop. If you create it yourself, use the context manager or call `await backend.aclose()` after use.

## When SFTP helps

At 20 ms of added round-trip delay, overwriting 1 MiB of UTF-8 text via the standard shell fallback took 24 shell commands. SFTP moved those bytes without staging Base64 data in command arguments. Reads were more sensitive to the shell implementation.

| 1 MiB operation | Shell fallback | Native SFTP |
| --- | ---: | ---: |
| Read, stock shell | 1,233 ms | 94 ms |
| Overwrite, stock shell | 1,729 ms | 183 ms |
| Read, experimental shell optimization | 91 ms | 95 ms |
| Overwrite, experimental shell optimization | 1,701 ms | 184 ms |

Each row reports medians of six paired trials on one Linux host. Each comparison used one authenticated AsyncSSH connection to loopback OpenSSH for both methods. This isolates filesystem overhead. The [experimental shell change](https://github.com/pydantic/pydantic-ai/issues/18337) reduced a 1 MiB read to a single command and edged out SFTP in that test. It left the write path unchanged.

[Inspect the raw data, methodology and reproduction steps](benchmarks/README.md). These measurements exclude login time, a live Docker daemon and cross-VM traffic.

## Requirements and limits

- Use an existing Linux target with a POSIX shell, SSH command execution and SFTP enabled. Commands and SFTP must see the same paths. Overwrites require the OpenSSH POSIX rename extension and permission to stage a file in the destination directory.
- The remote account determines access. The working directory sets the starting path and provides no isolation. Use a dedicated account and an isolated environment for untrusted commands. Avoid concurrent changes to directory symlinks during recursive operations.
- Files are read into memory. Writes stage a temporary file and rename it over the destination. Replacement can change inode identity and hard-link behavior. File size and command output limits apply independently.
- The agent capability defaults to `authority="none"`. Set `read_only=True` to refuse writes and command execution through the wrapped workspace. A caller-owned raw backend retains its own privileges.
- Host key checking uses the configured known-hosts file. Agent forwarding is disabled. Set `config` explicitly to supply a trusted SSH config file. Use the built-in OpenSSH workspace if you depend on system client behavior or the server lacks SFTP.
- Command cleanup uses Linux procfs and is best effort after cancellation or a disconnect. A dropped connection does not imply a remote command stopped.

| Setting | Default | Scope |
| --- | ---: | --- |
| `max_commands` | 8 | Concurrent execution channels |
| `output_limit` | 10 MiB | Captured output per command |
| `max_file_bytes` | 128 MiB | File transfer |
| `connect_timeout` | 20 s | Connection and SFTP setup |
| `command_timeout` | None | Command execution |
| `io_timeout` | 120 s | Filesystem operation |
| `keepalive_interval` | 30 s | SSH keepalive |

## Development

```sh
python -m pip install -e '.[test]'
python -m pytest -m 'not integration'
python benchmarks/verify.py
```

The full suite exercises Pydantic AI's `WorkspaceBackendSuite`, native file operations, concurrent commands and agent runs using test models. Integration tests require a disposable non-root OpenSSH account. Tests create and remove temporary directories and exercise loss of the remote working directory. Never point them at a production host.

To run all tests on a disposable Linux machine with OpenSSH server and client installed, use a non-root account and run the following command.

```sh
python scripts/test_openssh.py -q
```

The [CI workflow](.github/workflows/ci.yml) uses the same helper on Python 3.11, 3.12 and 3.13. The helper starts an OpenSSH server on loopback, creates temporary keys and a known-hosts file, and stops the server after pytest exits. The server runs commands as the current user.
