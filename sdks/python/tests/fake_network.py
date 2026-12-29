"""In-process stand-in for the network, so tests need no TCP port.

`FakeNetwork` replaces the `socket` module inside `sandboxapi.transport`. Every connection
is one end of a socket pair; a small HTTP handler answers on the other end. The SDK's real
connect, TLS, header and body code runs unchanged.
"""

from __future__ import annotations

import errno
from http.server import BaseHTTPRequestHandler
import json
import select
import socket
import threading
import time
from typing import Any
import unittest
from unittest import mock


class _ClientSocket(socket.socket):
    network: FakeNetwork
    peer: socket.socket

    def connect(self, address: Any) -> None:
        self.network.connects.append(address)
        self.network.on_connect(self, address)

    def setsockopt(self, *args: Any) -> None:
        """TCP options do not exist on a socket pair."""


class _Handler(BaseHTTPRequestHandler):
    server: Any

    def log_message(self, *args: Any) -> None:
        return

    def _answer(self) -> None:
        length = int(self.headers.get("Content-Length") or "0")
        body = self.rfile.read(length)
        self.server.requests.append((self.command, self.path, dict(self.headers), body))
        reply = self.server.replies.pop(0)
        if callable(reply):
            reply = reply()
        try:
            self._write(reply)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _write(self, reply: dict[str, Any]) -> None:
        if reply.get("hang_up"):
            return
        status = reply.get("status", 200)
        self.send_response(status)
        self.send_header("Content-Type", reply.get("type", "application/json"))
        for name, value in reply.get("headers", {}).items():
            self.send_header(name, value)
        self.end_headers()
        if "raw" in reply:
            self.wfile.write(reply["raw"])
        elif "body" in reply:
            self.wfile.write(json.dumps(reply["body"]).encode("utf-8"))
        stall: threading.Event | None = reply.get("stall")
        if stall is not None:
            stall.wait(10)

    do_GET = do_POST = do_PUT = do_DELETE = do_CONNECT = _answer


class FakeNetwork:
    """Answers each request with the next entry of `replies` (a dict, or a function returning one)."""

    def __init__(self, *replies: Any, addresses: int = 1) -> None:
        self.replies: list[Any] = list(replies)
        self.requests: list[tuple[str, str, dict[str, str], bytes]] = []
        self.connects: list[Any] = []
        self.addresses = addresses
        self.on_connect: Any = self.serve
        self._sockets: list[socket.socket] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(socket, name)

    def getaddrinfo(self, host: str, port: int, *args: Any) -> list[Any]:
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (f"192.0.2.{n + 1}", port))
            for n in range(self.addresses)
        ]

    def socket(self, *args: Any) -> socket.socket:
        ours, theirs = socket.socketpair()
        client = _ClientSocket(fileno=ours.detach())
        client.network = self
        client.peer = theirs
        self._sockets += [client, theirs]
        return client

    def serve(self, client: _ClientSocket, address: Any) -> None:
        def run() -> None:
            try:
                _Handler(client.peer, ("in-process", 0), self)  # type: ignore[arg-type]
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                client.peer.close()

        threading.Thread(target=run, daemon=True).start()

    def install(self, test: unittest.TestCase) -> FakeNetwork:
        patcher = mock.patch("sandboxapi.transport.socket", self)
        patcher.start()
        test.addCleanup(self._close)
        test.addCleanup(patcher.stop)
        return self

    def _close(self) -> None:
        for sock in self._sockets:
            sock.close()


def refuse(client: _ClientSocket, address: Any) -> None:
    raise ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused")


def drop_packets(client: _ClientSocket, address: Any) -> None:
    """Behave like connect() to a host that never answers: only a timeout or shutdown ends it."""
    if select.select([client], [], [], client.gettimeout())[0]:
        raise ConnectionResetError(errno.ECONNRESET, "Connection reset by peer")
    raise TimeoutError("timed out")


def accept_silently(client: _ClientSocket, address: Any) -> None:
    """Connect, but never say anything: a TLS handshake then stalls."""


def eventually(condition: Any, timeout: float = 2.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.005)
    return bool(condition())
