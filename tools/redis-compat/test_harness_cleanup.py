"""Unit tests for the harness cleanup ownership checks (no Docker needed).

    python3 -m unittest tools/redis-compat/test_harness_cleanup.py
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import harness  # noqa: E402


def _labels(pid: int | str) -> dict[str, str]:
    return {"sfs1040.run": "r", "sfs1040.pid": str(pid), "sfs1040.host": socket.gethostname()}


class OwnerAliveTest(unittest.TestCase):
    def test_live_process_is_alive(self) -> None:
        self.assertTrue(harness._owner_alive(_labels(os.getpid())))

    @unittest.skipUnless(os.name == "posix", "POSIX liveness probe")
    def test_exited_process_is_not_alive(self) -> None:
        child = subprocess.Popen([sys.executable, "-c", "pass"])
        child.wait()
        self.assertFalse(harness._owner_alive(_labels(child.pid)))

    def test_other_host_is_never_judged(self) -> None:
        labels = _labels(os.getpid()) | {"sfs1040.host": "some-other-host"}
        with mock.patch.object(harness.os, "kill") as kill:
            self.assertTrue(harness._owner_alive(labels))
        kill.assert_not_called()

    def test_windows_never_signals_the_owner(self) -> None:
        # os.kill(pid, 0) terminates the process on Windows, so it must not be called.
        with mock.patch.object(harness.os, "name", "nt"), mock.patch.object(harness.os, "kill") as kill:
            self.assertTrue(harness._owner_alive(_labels(12345)))
        kill.assert_not_called()

    @unittest.skipUnless(os.name == "posix", "POSIX liveness probe")
    def test_missing_pid_label_is_stale(self) -> None:
        labels = _labels(1)
        del labels["sfs1040.pid"]
        self.assertFalse(harness._owner_alive(labels))

    def test_parse_labels(self) -> None:
        self.assertEqual(
            harness._parse_labels("sfs1040.run=x-1,sfs1040.pid=42,sfs1040.host=h"),
            {"sfs1040.run": "x-1", "sfs1040.pid": "42", "sfs1040.host": "h"},
        )


if __name__ == "__main__":
    unittest.main()
