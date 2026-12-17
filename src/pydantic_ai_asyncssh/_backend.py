"""Public Pydantic AI workspace backend."""

from ._commands import CommandMixin
from ._filesystem import FilesystemMixin


class AsyncSSHWorkspaceBackend(CommandMixin, FilesystemMixin):
    """AsyncSSH/SFTP backend for a pre-existing POSIX environment.

    Use as an async context manager, or call aclose() after use. No connection
    is made at construction. The working directory must already exist.
    """
