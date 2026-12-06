"""Unit tests for the harness RESP2 parser (no Docker needed).

    python3 -m unittest tools/redis-compat/test_resp.py
"""

from __future__ import annotations

import socket
import sys
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from resp import Conn, ConnectionClosed, RespError  # noqa: E402


def _reply_to(payload: bytes) -> object:
    """Serve one canned reply to one command and return what Conn parses."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)

    def serve() -> None:
        peer, _ = listener.accept()
        with peer:
            peer.recv(1024)
            peer.sendall(payload)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        with Conn("127.0.0.1", listener.getsockname()[1], timeout=5) as conn:
            return conn.call_raw("PING")
    finally:
        thread.join(5)
        listener.close()


class RespParserTest(unittest.TestCase):
    def test_valid_replies(self) -> None:
        self.assertEqual(_reply_to(b"$3\r\na\x00b\r\n"), b"a\x00b")
        self.assertEqual(_reply_to(b"*2\r\n:1\r\n$0\r\n\r\n"), [1, b""])
        self.assertEqual(_reply_to(b"-ERR boom\r\n"), RespError("ERR boom"))

    def test_minus_one_is_null(self) -> None:
        self.assertIsNone(_reply_to(b"$-1\r\n"))
        self.assertIsNone(_reply_to(b"*-1\r\n"))

    def test_other_negative_lengths_are_rejected(self) -> None:
        for payload in (b"$-2\r\n", b"*-5\r\n"):
            with self.subTest(payload=payload), self.assertRaises(ConnectionClosed):
                _reply_to(payload)

    def test_bulk_without_crlf_terminator_is_rejected(self) -> None:
        with self.assertRaises(ConnectionClosed):
            _reply_to(b"$3\r\nabcXY")

    def test_non_numeric_length_is_rejected(self) -> None:
        with self.assertRaises(ConnectionClosed):
            _reply_to(b"$abc\r\n")


if __name__ == "__main__":
    unittest.main()
