"""Unit tests for macOS lsof classification, bounded mount probes, and post-kill cleanup."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import windows_cache_upgrade as driver  # noqa: E402


def completed(returncode: int, stdout: str = "", stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(["lsof"], returncode, stdout, stderr)


class MacosLsofClassificationTests(unittest.TestCase):
    def test_exit_zero_parses_open_paths_under_target_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp).resolve() / "cache"
            cache.mkdir()
            # The mocked macOS lsof record uses "/" after the host-native root.
            out = f"p1234\nn{cache}/meta.db\nn{cache}_other/file\np5678\nn{cache}/sub/index.redb\n"
            with mock.patch.object(driver, "MACOS", True), mock.patch.object(
                driver, "run_bounded", return_value=completed(0, stdout=out)
            ):
                self.assertEqual(
                    driver.open_paths_under(cache),
                    [f"{cache}/meta.db (pid 1234)", f"{cache}/sub/index.redb (pid 5678)"],
                )

    def test_exit_zero_matches_resolved_symlink_and_dir_itself(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            real_dir = Path(tmp).resolve() / "real_cache"
            real_dir.mkdir()
            link_dir = Path(tmp) / "link_cache"
            link_dir.symlink_to(real_dir)
            out = f"p111\nn{real_dir}\nn{real_dir}/meta.db\nn{real_dir}_other/file\n"
            with mock.patch.object(driver, "MACOS", True), mock.patch.object(
                driver, "run_bounded", return_value=completed(0, stdout=out)
            ):
                self.assertEqual(
                    driver.open_paths_under(link_dir),
                    [f"{real_dir} (pid 111)", f"{real_dir}/meta.db (pid 111)"],
                )

    def test_exit_one_empty_output_and_stderr_means_no_handles(self) -> None:
        with mock.patch.object(driver, "MACOS", True), mock.patch.object(
            driver, "run_bounded", return_value=completed(1)
        ):
            self.assertEqual(driver.open_paths_under(Path("/tmp/cache")), [])

    def test_exit_one_with_only_benign_lsof_warnings_means_no_handles(self) -> None:
        stderr = (
            "lsof: WARNING: can't stat() fusefs file system /Volumes/other\n"
            "lsof: WARNING: can't stat() apfs file system /System/Volumes/Data\n"
        )
        with mock.patch.object(driver, "MACOS", True), mock.patch.object(
            driver, "run_bounded", return_value=completed(1, stderr=stderr)
        ):
            self.assertEqual(driver.open_paths_under(Path("/tmp/cache")), [])

    def test_exit_one_with_real_error_fails_closed(self) -> None:
        stderr = "lsof: status error on /tmp/cache: Permission denied\n"
        with mock.patch.object(driver, "MACOS", True), mock.patch.object(
            driver, "run_bounded", return_value=completed(1, stderr=stderr)
        ):
            with self.assertRaises(RuntimeError) as ctx:
                driver.open_paths_under(Path("/tmp/cache"))
            self.assertIn("exit=1", str(ctx.exception))
            self.assertIn("Permission denied", str(ctx.exception))

    def test_exit_one_with_warning_and_error_fails_closed(self) -> None:
        stderr = "lsof: WARNING: can't stat() fusefs\nlsof: status error on /tmp/cache: No such file\n"
        with mock.patch.object(driver, "MACOS", True), mock.patch.object(
            driver, "run_bounded", return_value=completed(1, stderr=stderr)
        ):
            with self.assertRaises(RuntimeError) as ctx:
                driver.open_paths_under(Path("/tmp/cache"))
            self.assertIn("No such file", str(ctx.exception))

    def test_exit_one_with_unexpected_stdout_fails_closed(self) -> None:
        with mock.patch.object(driver, "MACOS", True), mock.patch.object(
            driver, "run_bounded", return_value=completed(1, stdout="p42\nn/tmp/cache/a\n")
        ):
            with self.assertRaises(RuntimeError) as ctx:
                driver.open_paths_under(Path("/tmp/cache"))
            self.assertIn("exit=1", str(ctx.exception))

    def test_other_nonzero_exit_fails_closed(self) -> None:
        with mock.patch.object(driver, "MACOS", True), mock.patch.object(
            driver, "run_bounded", return_value=completed(2, stderr="lsof: fatal error\n")
        ):
            with self.assertRaises(RuntimeError) as ctx:
                driver.open_paths_under(Path("/tmp/cache"))
            self.assertIn("exit=2", str(ctx.exception))
            self.assertIn("fatal error", str(ctx.exception))

    def test_timeout_propagates_and_records_failed_check(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = mock.Mock()
            run.out = Path(tmp)
            recorded: list[tuple[str, bool, str]] = []

            def fake_check(name: str, ok: bool, detail: str = "", fatal: bool = True) -> None:
                recorded.append((name, bool(ok), detail))
                if not ok and fatal:
                    raise RuntimeError(f"check failed: {name}")

            run.check.side_effect = fake_check
            client = driver.Client(run, "client", str(Path(tmp) / "mnt"))
            with mock.patch.object(driver, "POSIX", True), mock.patch.object(
                driver, "MACOS", True
            ), mock.patch.object(
                driver, "run_bounded", side_effect=driver.Timeout("lsof timed out after 120s")
            ):
                with self.assertRaises(RuntimeError):
                    client.no_residual_handles("new")
            self.assertEqual(len(recorded), 1)
            self.assertFalse(recorded[0][1])
            self.assertIn("lsof timed out after 120s", recorded[0][2])


class BoundedProbeAndCleanupTests(unittest.TestCase):
    def test_probe_mount_ready_times_out_on_blocked_listdir(self) -> None:
        release = threading.Event()

        def blocking_listdir(_path: Path) -> list[str]:
            release.wait(timeout=5.0)
            return []

        try:
            with mock.patch.object(driver.os, "listdir", side_effect=blocking_listdir):
                with self.assertRaises(driver.Timeout):
                    driver.probe_mount_ready(Path("/tmp"), Path("/tmp/.probe"), write_probe=False, timeout=0.05)
        finally:
            release.set()

    def test_stop_quietly_detaches_after_kill_and_does_not_raise(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = mock.Mock()
            run.out = Path(tmp)
            run.bins = {"new": Path("/bin/true")}
            client = driver.Client(run, "client", str(Path(tmp) / "mnt"))
            proc = mock.Mock()
            proc.poll.return_value = None
            proc.wait.side_effect = [subprocess.TimeoutExpired(["studiofs"], 120), 0]
            client.proc = proc

            with mock.patch.object(driver, "umount_quietly"), mock.patch.object(
                client, "detach_after_kill", side_effect=driver.Timeout("mount table timed out")
            ) as detach_mock:
                stopped = client.stop_quietly()

            self.assertTrue(stopped)
            self.assertIsNone(client.proc)
            proc.kill.assert_called_once()
            detach_mock.assert_called_once()
            run.say.assert_called()

    def test_stop_quietly_returns_false_when_kill_wait_times_out(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = mock.Mock()
            run.out = Path(tmp)
            run.bins = {"new": Path("/bin/true")}
            client = driver.Client(run, "client", str(Path(tmp) / "mnt"))
            proc = mock.Mock()
            proc.poll.return_value = None
            proc.wait.side_effect = [
                subprocess.TimeoutExpired(["studiofs"], 120),
                subprocess.TimeoutExpired(["studiofs"], 60),
            ]
            client.proc = proc

            with mock.patch.object(driver, "umount_quietly"), mock.patch.object(
                client, "detach_after_kill"
            ) as detach_mock:
                stopped = client.stop_quietly()

            self.assertFalse(stopped)
            self.assertIs(client.proc, proc)
            proc.kill.assert_called_once()
            detach_mock.assert_not_called()
            run.say.assert_called()

    def test_stop_quietly_detaches_when_proc_already_exited(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = mock.Mock()
            run.out = Path(tmp)
            run.bins = {"new": Path("/bin/true")}
            client = driver.Client(run, "client", str(Path(tmp) / "mnt"))
            proc = mock.Mock()
            proc.poll.return_value = -9
            client.proc = proc

            with mock.patch.object(client, "detach_after_kill") as detach_mock, mock.patch.object(
                client, "wait_drive_gone", return_value=True
            ):
                stopped = client.stop_quietly()

            self.assertTrue(stopped)
            self.assertIsNone(client.proc)
            detach_mock.assert_called_once()

    def test_macos_mounted_raises_on_nonzero_mount_exit(self) -> None:
        with mock.patch.object(driver, "MACOS", True), mock.patch.object(
            driver, "run_bounded", return_value=completed(1, stderr="mount: failed\n")
        ):
            with self.assertRaises(RuntimeError) as ctx:
                driver.mounted("/tmp/mnt")
            self.assertIn("exit=1", str(ctx.exception))
            self.assertIn("mount: failed", str(ctx.exception))

    def test_sequence_skips_destroy_when_stop_quietly_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run = mock.Mock()
            run.out = Path(tmp)
            run.run_id = "rtest"
            run.schema = "sfs1146_rtest"
            run.dsn = "postgres://example"
            run.env = {
                "STUDIOFS_S3_ENDPOINT": "http://127.0.0.1:9000",
                "STUDIOFS_S3_BUCKET": "bucket",
                "STUDIOFS_S3_ACCESS_KEY": "key",
                "STUDIOFS_S3_SECRET_KEY": "secret",
            }
            cli_calls: list[list[str]] = []

            def fake_cli(_self, _ver, args, _name, **_kwargs):
                cli_calls.append(args)
                if args[0] == "init":
                    raise RuntimeError("boom after init")
                return 0, ""

            with mock.patch.object(driver.Client, "cli", fake_cli), mock.patch.object(
                driver.Client, "stop_quietly", side_effect=[False, True]
            ):
                with self.assertRaises(RuntimeError):
                    driver.sequence(run, keep=False)

            self.assertFalse(any(args[0] == "destroy" for args in cli_calls))
            run.check.assert_called_once()
            self.assertIn("destroy", run.check.call_args.args[0])
            self.assertFalse(run.check.call_args.args[1])


if __name__ == "__main__":
    unittest.main()
