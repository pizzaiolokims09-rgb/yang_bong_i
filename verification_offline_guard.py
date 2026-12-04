"""Process-local network guard for unit and contract tests.

The production code is intentionally untouched. The canonical offline test runner
installs this guard before discovering tests so an accidental real HTTP/DNS call
fails immediately instead of reaching KIS, Gemini, or another external service.
"""
from __future__ import annotations

import socket
from contextlib import ExitStack, contextmanager
from unittest import mock


class OfflineNetworkError(RuntimeError):
    """Raised when an offline test attempts network access."""


def _blocked(*_args, **_kwargs):
    raise OfflineNetworkError(
        "network access is disabled by the offline test runner; "
        "use a fake adapter or recorded contract fixture"
    )


@contextmanager
def block_external_network():
    """Block DNS plus TCP/UDP connection attempts for the current process."""
    with ExitStack() as stack:
        stack.enter_context(mock.patch.object(socket, "create_connection", _blocked))
        stack.enter_context(mock.patch.object(socket, "getaddrinfo", _blocked))
        stack.enter_context(mock.patch.object(socket.socket, "connect", _blocked))
        stack.enter_context(mock.patch.object(socket.socket, "connect_ex", _blocked))
        stack.enter_context(mock.patch.object(socket.socket, "sendto", _blocked))
        yield

