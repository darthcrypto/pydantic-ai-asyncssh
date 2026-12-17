"""Real local OpenSSH, paired text comparisons with configurable link delay.

Linux, non-root, loopback only, ephemeral keys. Use only on a disposable test
machine. All payloads are synthetic. No user SSH configuration is modified.
"""

import argparse
import asyncio
import csv
import getpass
import hashlib
import os
import platform
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import asynccontextmanager
from importlib.metadata import version
from pathlib import Path

from payload import make_text

os.environ["PYDANTIC_AI_NO_BANNER"] = "1"
os.environ["PYDANTIC_AI_NO_VERSION_CHECK"] = "1"
from pydantic_ai.workspaces import SupportsFilesystem, Workspace

from pydantic_ai_asyncssh import AsyncSSHWorkspaceBackend

ADDR = "127.0.0.1"
SIZES = [4096, 65536, 65537, 131072, 1048576]
NAMES = ("shell", "SFTP")
COUNT = 0


def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def output(*args):
    global COUNT
    writer.writerow(args)
    sys.stdout.flush()
    COUNT += 1


def log(*args):
    print(*args, file=sys.stderr, flush=True)


class CountCalls:
    calls = 0

    async def run(self, *args, **kwargs):
        self.calls += 1
        return await super().run(*args, **kwargs)


class Candidate(CountCalls, AsyncSSHWorkspaceBackend):
    pass


class ShellOnly:
    """Expose only Pydantic's command protocol on the *same* persistent SSH transport."""

    calls = 0

    def __init__(self, backend):
        self.backend = backend

    @property
    def ref(self):
        return self.backend.ref

    async def working_dir(self):
        return await self.backend.working_dir()

    async def run(self, *args, **kwargs):
        self.calls += 1
        return await self.backend.run(*args, **kwargs)


class Link:
    """Delay each TCP stream in order, without stopping reception during delay."""

    def __init__(self, target):
        self.target = target
        self.half = 0.0
        self.connections = 0

    async def copy(self, reader, writer):
        queue = asyncio.Queue(128)
        loop = asyncio.get_running_loop()

        async def receive():
            while True:
                packet = await reader.read(65536)
                await queue.put((loop.time() + self.half, packet))
                if not packet:
                    return

        producer = asyncio.create_task(receive())
        try:
            while True:
                due, packet = await queue.get()
                delta = due - loop.time()
                if delta > 0:
                    await asyncio.sleep(delta)
                if not packet:
                    if writer.can_write_eof():
                        writer.write_eof()
                    return
                writer.write(packet)
                await writer.drain()
        finally:
            producer.cancel()
            await asyncio.gather(producer, return_exceptions=True)

    async def accept(self, reader, writer):
        self.connections += 1
        peer = None
        tasks = []
        try:
            remote, peer = await asyncio.open_connection(ADDR, self.target)
            tasks = [
                asyncio.create_task(self.copy(reader, peer)),
                asyncio.create_task(self.copy(remote, writer)),
            ]
            await asyncio.gather(*tasks)
        except (OSError, asyncio.CancelledError):
            pass
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if peer:
                peer.close()
            writer.close()


async def echo(reader, writer):
    try:
        while data := await reader.read(16):
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()


def port(server):
    return server.sockets[0].getsockname()[1]


async def calibrate(delay):
    # A separate echo link samples the same scheduling algorithm and delay.
    async with await asyncio.start_server(echo, ADDR, 0) as end:
        link = Link(port(end))
        link.half = delay / 2000
        async with await asyncio.start_server(link.accept, ADDR, 0) as proxy:
            reader, writer = await asyncio.open_connection(ADDR, port(proxy))
            samples = []
            for _ in range(12):
                t = time.perf_counter_ns()
                writer.write(b"t")
                await writer.drain()
                check(await reader.readexactly(1) == b"t", "echo mismatch")
                samples.append((time.perf_counter_ns() - t) / 1e6)
            writer.close()
            await writer.wait_closed()
    return round(statistics.median(samples[1:]), 3)


async def terminate(proc):
    if proc.returncode is None:
        proc.terminate()
        try:
            await asyncio.wait_for(proc.wait(), 3)
        except TimeoutError:
            proc.kill()
            await proc.wait()


@asynccontextmanager
async def sessions(d):
    check(os.getuid() != 0, "Run as an unprivileged Linux user")
    daemon = shutil.which("sshd") or "/usr/sbin/sshd"
    user = getpass.getuser()
    work = d / "data"
    work.mkdir(mode=0o700)
    for key in ("serverkey", "clientkey"):
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-f", str(d / key), "-N", ""], check=True)
    with socket.socket() as sock:
        sock.bind((ADDR, 0))
        sshport = sock.getsockname()[1]
    serverconfig = d / "server.conf"
    serverconfig.write_text(f"""ListenAddress {ADDR}
Port {sshport}
HostKey {d}/serverkey
PidFile {d}/sshd.pid
AuthorizedKeysFile {d}/clientkey.pub
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
AllowUsers {user}
DisableForwarding yes
PermitTTY no
UseDNS no
PrintMotd no
LogLevel ERROR
Subsystem sftp internal-sftp
""")
    server = await asyncio.create_subprocess_exec(daemon, "-D", "-e", "-f", str(serverconfig))
    try:
        for _ in range(120):
            if (d / "sshd.pid").exists() or server.returncode is not None:
                break
            await asyncio.sleep(0.025)
        check(server.returncode is None, "sshd did not start")
        link = Link(sshport)
        async with await asyncio.start_server(link.accept, ADDR, 0) as proxy:
            ssh_port = port(proxy)
            known = d / "known"
            known.write_text(f"[{ADDR}]:{ssh_port} " + (d / "serverkey.pub").read_text())
            async with Candidate(
                ADDR,
                username=user,
                port=ssh_port,
                known_hosts=str(known),
                working_dir=str(work),
                client_keys=[d / "clientkey"],
            ) as sftp:
                stock = ShellOnly(sftp)
                check(
                    not isinstance(stock, SupportsFilesystem) and isinstance(sftp, SupportsFilesystem),
                    "dispatch",
                )
                b = dict(zip(NAMES, (stock, sftp), strict=True))
                for back in b.values():
                    check(await back.working_dir() == str(work), "wrong working directory")
                    res = await back.run(["id", "-u"])
                    check(res.exit_code == 0 and int(res.stdout) == os.getuid(), "wrong login")
                yield b, work, link
    finally:
        await terminate(server)


async def measure(backends, work, link, options):
    ws = {key: Workspace(b) for key, b in backends.items()}
    f = work / "report.txt"
    for name in NAMES:
        # Unmeasured correctness probe, including mixed newlines and a UTF-8 emoji.
        for value in ("", "A\r\nB\nC\tπ🙂e\u0301", "a" * 65535 + "🙂" + "é\n"):
            await ws[name].write_text(f.name, value)
            check(f.read_bytes() == value.encode(), "warm write")
            check(await ws[name].read_text(f.name) == value, "warm read")
    if options.mode == "agent":
        from agent_tools import probe

        for name in NAMES:
            f.unlink(missing_ok=True)
            body = make_text(4096, 1)
            await probe(backends[name], "write_file", f.name, body)
            check(f.read_bytes() == body.encode(), "warm agent write failed")
            await probe(backends[name], "read_file", f.name, body)
    output(
        "baseline",
        "delay_ms",
        "echo_rtt_ms",
        "kind",
        "size_bytes",
        "chars",
        "operation",
        "pair",
        "position",
        "backend",
        "ms",
        "shell_calls",
        "sha256",
    )
    for di, delay in enumerate(options.delay):
        link.half = delay / 2000
        rtt = await calibrate(delay)
        log("added delay", delay, "ms, observed TCP echo RTT", rtt, "ms")
        for name in NAMES:
            await ws[name].write_text(f.name, "start\n")
            check(await ws[name].read_text(f.name) == "start\n", "warm check")
        for si, size in enumerate(options.size):
            for pair in range(1, options.reps + 1):
                body = make_text(size, pair, options.ascii)
                data = body.encode("utf-8")
                old = make_text(size, pair + 100, options.ascii).encode()
                digest = hashlib.sha256(data).hexdigest()
                ops = (
                    ("read_text", "write_text", "create_text")
                    if options.mode == "direct"
                    else ("read_file", "write_file")
                )
                for oi, op in enumerate(ops):
                    if op == "create_text" and options.skip_create:
                        continue
                    returns = []
                    for position, key in enumerate(NAMES if (di + si + pair + oi) % 2 else NAMES[::-1], 1):
                        backend = backends[key]
                        w = ws[key]
                        if op in ("read_text", "read_file"):
                            f.write_bytes(data)
                        elif op == "write_text":
                            f.write_bytes(old)
                        else:
                            f.unlink(missing_ok=True)
                        before = backend.calls
                        if options.mode == "agent":
                            duration, reply = await probe(backend, op, f.name, body)
                            returns.append(reply)
                        elif op == "read_text":
                            start = time.perf_counter_ns()
                            text = await w.read_text(f.name)
                            duration = (time.perf_counter_ns() - start) / 1e6
                            check(text == body and text.encode() == data, "text mismatch")
                        else:
                            start = time.perf_counter_ns()
                            await w.write_text(f.name, body)
                            duration = (time.perf_counter_ns() - start) / 1e6
                        count = backend.calls - before
                        check(f.read_bytes() == data, "on-disk bytes mismatch")
                        check(link.connections == 1, "unexpected reconnect")
                        output(
                            "shared",
                            delay,
                            rtt,
                            "ASCII" if options.ascii else "UTF-8",
                            size,
                            len(body),
                            op,
                            pair,
                            position,
                            key,
                            round(duration, 4),
                            count,
                            digest,
                        )
                    if op == "read_file":
                        check(returns[0] == returns[1], "read tool outputs differ")
            log("done", delay, size, options.reps, "pairs per operation")
    log("success", COUNT - 1, "measurements, SSH connections", link.connections)


async def main(options):
    log("Run settings", vars(options))
    log(
        platform.platform(),
        platform.python_version(),
        *[
            f"{p}={version(p)}"
            for p in (
                "pydantic-ai-slim",
                "pydantic-ai-harness",
                "pydantic-ai-asyncssh",
                "asyncssh",
                "cryptography",
            )
        ],
    )
    subprocess.run(["ssh", "-V"], check=True)
    # OpenSSH checks parents of AuthorizedKeysFile and rejects a world-writable /tmp.
    with tempfile.TemporaryDirectory(prefix=".pyd-text-", dir=Path.home()) as base:
        async with sessions(Path(base)) as args:
            await measure(*args, options)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["direct", "agent"], default="direct")
    parser.add_argument("--delay", type=int, nargs="+", default=[0, 20])
    parser.add_argument("--size", type=int, nargs="+", default=SIZES)
    parser.add_argument("--reps", type=int, default=6)
    parser.add_argument("--skip-create", action="store_true")
    parser.add_argument("--ascii", action="store_true")
    opts = parser.parse_args()
    if min(opts.delay) < 0 or min(opts.size) < 64 or opts.reps < 1:
        parser.error("Use nonnegative delay, at least 64 bytes and at least one pair.")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    asyncio.run(main(opts))
