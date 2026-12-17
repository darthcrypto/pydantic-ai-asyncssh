"""Run the test suite on an unprivileged Linux machine using a temporary OpenSSH server.

The server accepts only a generated key on loopback. Test commands run as the
current user, so use a disposable runner. No system SSH settings are changed.
"""

import os
import pwd
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def run(root: Path) -> int:
    host = "127.0.0.1"
    user = pwd.getpwuid(os.getuid()).pw_name
    sshd = shutil.which("sshd") or "/usr/sbin/sshd"
    with socket.socket() as sock:
        sock.bind((host, 0))
        port = sock.getsockname()[1]

    for key in ("host", "client"):
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "test", "-f", str(root / key)],
            check=True,
        )
    (root / "workspace").mkdir(mode=0o700)
    (root / "known_hosts").write_text(f"[{host}]:{port} " + (root / "host.pub").read_text())
    config = root / "sshd_config"
    config.write_text(f"""ListenAddress {host}
Port {port}
HostKey {root}/host
PidFile {root}/sshd.pid
AuthorizedKeysFile {root}/client.pub
AllowUsers {user}
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
DisableForwarding yes
PermitTTY no
UseDNS no
LogLevel ERROR
Subsystem sftp internal-sftp
""")
    env = os.environ.copy()
    env.pop("SSH_AUTH_SOCK", None)
    env.update(
        SSH_TEST_HOST=host,
        SSH_TEST_PORT=str(port),
        SSH_TEST_USER=user,
        SSH_TEST_KEY=str(root / "client"),
        SSH_TEST_KNOWN_HOSTS=str(root / "known_hosts"),
        SSH_TEST_ROOT=str(root / "workspace"),
    )
    with subprocess.Popen([sshd, "-D", "-e", "-f", str(config)]) as server:
        try:
            deadline = time.monotonic() + 10
            while not (root / "sshd.pid").exists():
                if server.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("The temporary OpenSSH server did not start")
                time.sleep(0.05)
            args = [sys.executable, "-m", "pytest", "tests", *sys.argv[1:]]
            return subprocess.run(args, cwd=Path(__file__).resolve().parents[1], env=env).returncode
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()


if __name__ == "__main__":
    if os.getuid() == 0:
        sys.exit("Run as an unprivileged Linux user")
    # OpenSSH checks parents of AuthorizedKeysFile and rejects a world-writable /tmp.
    with tempfile.TemporaryDirectory(prefix=".workspace-test-", dir=Path.home()) as directory:
        sys.exit(run(Path(directory)))
