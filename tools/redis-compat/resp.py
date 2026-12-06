"""Minimal binary-safe RESP2 client (stdlib only) for the SFS-1040 harness.

The harness deliberately avoids third-party Redis clients so that every byte
sent to and received from the server is visible and reproducible. Replies are
decoded as follows:

* simple string  -> ``str``
* error          -> ``RespError`` instance (returned, not raised, inside
                    pipelines / EXEC arrays; raised by ``Conn.call``)
* integer        -> ``int``
* bulk string    -> ``bytes`` (``None`` for the null bulk)
* array          -> ``list`` (``None`` for the null array)
"""

from __future__ import annotations

import socket
from typing import Any, Iterable

Arg = bytes | str | int | float


class RespError(Exception):
    """A server ``-ERR ...`` reply."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message

    @property
    def kind(self) -> str:
        return self.message.split(" ", 1)[0]

    def __repr__(self) -> str:
        return f"RespError({self.message!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, RespError) and other.message == self.message

    def __hash__(self) -> int:
        return hash(self.message)


class ConnectionClosed(Exception):
    """The server closed the connection (or the socket failed)."""


def _encode_arg(arg: Arg) -> bytes:
    if isinstance(arg, bytes):
        return arg
    if isinstance(arg, str):
        return arg.encode()
    if isinstance(arg, bool):
        raise TypeError("bool is not a RESP argument")
    if isinstance(arg, (int, float)):
        return repr(arg).encode()
    raise TypeError(f"unsupported RESP argument type {type(arg)!r}")


def encode_command(args: Iterable[Arg]) -> bytes:
    parts = [_encode_arg(a) for a in args]
    out = [b"*%d\r\n" % len(parts)]
    for p in parts:
        out.append(b"$%d\r\n" % len(p))
        out.append(p)
        out.append(b"\r\n")
    return b"".join(out)


def _length(raw: bytes) -> int:
    """A RESP2 bulk/array length: -1 (null) or a non-negative integer."""
    try:
        n = int(raw)
    except ValueError as exc:
        raise ConnectionClosed(f"malformed RESP length {raw[:32]!r}") from exc
    if n < -1:
        raise ConnectionClosed(f"malformed RESP length {n}: only -1 denotes null")
    return n


class Conn:
    """One blocking RESP2 connection."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6379,
        timeout: float | None = 30.0,
        password: str | None = None,
        username: str | None = None,
    ) -> None:
        self.host = host
        self.port = port
        try:
            self.sock = socket.create_connection((host, port), timeout=timeout)
        except OSError as exc:
            raise ConnectionClosed(str(exc)) from exc
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._buf = bytearray()
        if password is not None:
            if username is not None:
                self.call("AUTH", username, password)
            else:
                self.call("AUTH", password)

    # -- low level -------------------------------------------------------
    def settimeout(self, timeout: float | None) -> None:
        self.sock.settimeout(timeout)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> "Conn":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def send(self, *args: Arg) -> None:
        self.send_raw(encode_command(args))

    def send_raw(self, data: bytes) -> None:
        try:
            self.sock.sendall(data)
        except OSError as exc:
            raise ConnectionClosed(str(exc)) from exc

    def _fill(self) -> None:
        try:
            chunk = self.sock.recv(1 << 20)
        except socket.timeout:
            raise
        except OSError as exc:
            raise ConnectionClosed(str(exc)) from exc
        if not chunk:
            raise ConnectionClosed("server closed connection")
        self._buf += chunk

    def _readline(self) -> bytes:
        while True:
            idx = self._buf.find(b"\r\n")
            if idx >= 0:
                line = bytes(self._buf[:idx])
                del self._buf[: idx + 2]
                return line
            self._fill()

    def _readexact(self, n: int) -> bytes:
        while len(self._buf) < n + 2:
            self._fill()
        if self._buf[n : n + 2] != b"\r\n":
            raise ConnectionClosed(f"malformed bulk reply: missing CRLF after {n} payload bytes")
        data = bytes(self._buf[:n])
        del self._buf[: n + 2]
        return data

    def read_reply(self) -> Any:
        line = self._readline()
        if not line:
            raise ConnectionClosed("empty reply line")
        tag, rest = line[:1], line[1:]
        if tag == b"+":
            return rest.decode(errors="replace")
        if tag == b"-":
            return RespError(rest.decode(errors="replace"))
        if tag == b":":
            return int(rest)
        if tag == b"$":
            n = _length(rest)
            return None if n == -1 else self._readexact(n)
        if tag == b"*":
            n = _length(rest)
            return None if n == -1 else [self.read_reply() for _ in range(n)]
        # RESP3 types are not negotiated; treat anything else as a protocol bug.
        raise ConnectionClosed(f"unexpected RESP tag {line[:32]!r}")

    # -- high level ------------------------------------------------------
    def call(self, *args: Arg) -> Any:
        """Send one command; raise ``RespError`` on an error reply."""
        self.send(*args)
        reply = self.read_reply()
        if isinstance(reply, RespError):
            raise reply
        return reply

    def call_raw(self, *args: Arg) -> Any:
        """Send one command; return an error reply as a ``RespError`` value."""
        self.send(*args)
        return self.read_reply()

    def pipeline(self, commands: list[tuple[Arg, ...]]) -> list[Any]:
        """Send all commands in one write, return every reply (errors as values)."""
        self.send_raw(b"".join(encode_command(c) for c in commands))
        return [self.read_reply() for _ in commands]
