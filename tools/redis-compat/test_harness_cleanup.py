"""Unit tests for the harness cleanup ownership checks (no Docker needed).

    python3 -m unittest tools/redis-compat/test_harness_cleanup.py
"""

from __future__ import annotations

import contextlib
import io
import os
import socket
import subprocess
import sys
import unittest
import uuid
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

    def test_missing_pid_label_is_kept(self) -> None:
        labels = _labels(1)
        del labels["sfs1040.pid"]
        with mock.patch.object(harness.os, "kill") as kill:
            self.assertTrue(harness._owner_alive(labels))
        kill.assert_not_called()

    @unittest.skipUnless(os.name == "posix", "POSIX liveness probe")
    def test_select_stale_keeps_live_owners_unless_forced(self) -> None:
        dead = subprocess.Popen([sys.executable, "-c", "pass"])
        dead.wait()
        entries = [("live-vol", _labels(os.getpid())), ("dead-vol", _labels(dead.pid))]
        self.assertEqual(harness.select_stale(entries, force=False), (["dead-vol"], 1))
        self.assertEqual(harness.select_stale(entries, force=True), (["live-vol", "dead-vol"], 0))

    def test_legacy_resource_without_owner_labels_is_kept(self) -> None:
        # Earlier harness revisions labelled only sfs1040.run: ownership is
        # unknown, so only `cleanup --force` may remove them.
        with mock.patch.object(harness.os, "kill") as kill:
            self.assertTrue(harness._owner_alive({"sfs1040.run": "old-run"}))
        kill.assert_not_called()

    def test_windows_guard_precedes_every_other_rule(self) -> None:
        with mock.patch.object(harness.os, "name", "nt"), mock.patch.object(harness.os, "kill") as kill:
            self.assertTrue(harness._owner_alive({"sfs1040.run": "old-run"}))
        kill.assert_not_called()

    def test_legacy_volume_names_match_exactly(self) -> None:
        names = [
            "sfs1040-redis-aof-always-1a2b3c4d-data",
            "sfs1040-kvrocks-sync-lowram-deadbeef-data",
            "sfs1040-redis-aof-always-1a2b3c4d-data-extra",
            "sfs1040-foreign-unlabelled",
            "other-sfs1040-redis-aof-always-1a2b3c4d-data",
            "sfs1040-postgres-x-1a2b3c4d-data",
        ]
        self.assertEqual(harness.legacy_volumes(names), names[:2])

    def test_legacy_candidates_excludes_any_labelled_volume(self) -> None:
        unlabelled = "sfs1040-redis-aof-always-1a2b3c4d-data"
        other_label = "sfs1040-redis-aof-always-2b3c4d5e-data"
        harness_label = "sfs1040-redis-aof-always-3c4d5e6f-data"
        stdout = (
            f"{unlabelled}\t\n"
            f"{other_label}\tcom.example.app=prod\n"
            f"{harness_label}\tsfs1040.run=r1\n"
        )
        with mock.patch.object(harness, "_docker", return_value=subprocess.CompletedProcess([], 0, stdout, "")):
            self.assertEqual(harness._legacy_candidates(), [unlabelled])

    def test_named_legacy_removal_reports_failure_and_confirmed_removals_only(self) -> None:
        a = "sfs1040-redis-aof-always-1a2b3c4d-data"
        b = "sfs1040-valkey-aof-always-2b3c4d5e-data"
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(harness, "_legacy_candidates", return_value=[a, b]), \
                mock.patch.object(
                    harness,
                    "_docker",
                    return_value=subprocess.CompletedProcess([], 1, "", "Error: volume is in use"),
                ), \
                contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            self.assertEqual(harness.remove_legacy_volumes([a]), 1)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("volume is in use", err.getvalue())

        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(harness, "_legacy_candidates", return_value=[a, b]), \
                mock.patch.object(
                    harness,
                    "_docker",
                    return_value=subprocess.CompletedProcess([], 1, f"{a}\n", "Error: b is in use"),
                ), \
                contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            self.assertEqual(harness.remove_legacy_volumes([a, b]), 1)
        self.assertIn("removed 1 named legacy volume(s)", out.getvalue())
        self.assertIn("b is in use", err.getvalue())

    def test_named_legacy_removal_refuses_non_candidates(self) -> None:
        candidate = "sfs1040-redis-aof-always-1a2b3c4d-data"
        with mock.patch.object(harness, "_legacy_candidates", return_value=[candidate]), \
                mock.patch.object(harness, "_docker") as docker:
            docker.return_value = subprocess.CompletedProcess([], 0, "", "")
            self.assertEqual(harness.remove_legacy_volumes(["someone-elses-volume"]), 1)
            docker.assert_not_called()
            self.assertEqual(harness.remove_legacy_volumes([candidate]), 0)
            docker.assert_called_once_with("volume", "rm", candidate, check=False)

    def test_cleanup_legacy_lists_without_removing_anything(self) -> None:
        candidate = "sfs1040-redis-aof-always-1a2b3c4d-data"
        buf = io.StringIO()
        with mock.patch.object(harness, "_legacy_candidates", return_value=[candidate]), \
                mock.patch.object(harness, "cleanup_stale") as stale, \
                mock.patch.object(harness, "_docker") as docker, \
                contextlib.redirect_stdout(buf):
            self.assertEqual(harness.main(["cleanup", "--legacy"]), 0)
        stale.assert_not_called()
        docker.assert_not_called()
        self.assertIn(candidate, buf.getvalue())

    def test_cleanup_legacy_rejects_force_and_remove(self) -> None:
        for argv in (
            ["cleanup", "--legacy", "--force"],
            ["cleanup", "--legacy", "--remove-legacy-volume", "v"],
            ["cleanup", "--force", "--remove-legacy-volume", "v"],
        ):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as cm:
                    harness.main(argv)
                self.assertEqual(cm.exception.code, 2)

    def test_cleanup_remove_legacy_volume_repeatable(self) -> None:
        with mock.patch.object(harness, "remove_legacy_volumes", return_value=0) as remove:
            self.assertEqual(
                harness.main(["cleanup", "--remove-legacy-volume", "a", "--remove-legacy-volume", "b"]),
                0,
            )
        remove.assert_called_once_with(["a", "b"])

    def test_parse_labels(self) -> None:
        self.assertEqual(
            harness._parse_labels("sfs1040.run=x-1,sfs1040.pid=42,sfs1040.host=h"),
            {"sfs1040.run": "x-1", "sfs1040.pid": "42", "sfs1040.host": "h"},
        )



class ImageAndSpecTest(unittest.TestCase):
    """Image build/report helpers and the pinned matrix's capabilities (Docker mocked)."""

    def test_ensure_image_skips_present_images_and_specs_without_dockerfile(self) -> None:
        present = subprocess.CompletedProcess([], 0, "linux/amd64\n", "")
        with mock.patch.object(harness, "_docker", return_value=present) as docker:
            harness.ensure_image(harness.ALL_SERVERS["eloqkv"])
            harness.ensure_image(harness.ALL_SERVERS["redis"])
        docker.assert_called_once_with(
            "image", "inspect", "--format", "{{.Os}}/{{.Architecture}}",
            harness.ALL_SERVERS["eloqkv"].image, check=False,
        )

    def test_ensure_image_builds_missing_local_image(self) -> None:
        spec = harness.ALL_SERVERS["eloqkv"]
        missing = subprocess.CompletedProcess([], 1, "", "No such image")
        built = subprocess.CompletedProcess([], 0, "", "")
        with mock.patch.object(harness, "_docker", side_effect=[missing, built]) as docker:
            harness.ensure_image(spec)
        build = docker.call_args_list[1]
        self.assertEqual(build.args, (
            "build", "--platform", "linux/amd64",
            "-f", str(harness.REPO_ROOT / spec.dockerfile), "-t", spec.image,
            str(harness.REPO_ROOT / spec.build_context),
        ))
        self.assertEqual(build.kwargs, {"check": False, "timeout": 600})

    def test_ensure_image_rebuilds_wrong_platform_image(self) -> None:
        spec = harness.ALL_SERVERS["lavik"]
        wrong_arch = subprocess.CompletedProcess([], 0, "linux/arm64\n", "")
        built = subprocess.CompletedProcess([], 0, "", "")
        with mock.patch.object(harness, "_docker", side_effect=[wrong_arch, built]) as docker:
            harness.ensure_image(spec)
        self.assertEqual(len(docker.call_args_list), 2)
        build = docker.call_args_list[1]
        self.assertEqual(build.args[:3], ("build", "--platform", "linux/amd64"))

    def test_ensure_image_raises_with_build_output_on_failure(self) -> None:
        missing = subprocess.CompletedProcess([], 1, "", "")
        failed = subprocess.CompletedProcess([], 1, "step 3 failed", "boom")
        with mock.patch.object(harness, "_docker", side_effect=[missing, failed]), \
                self.assertRaisesRegex(RuntimeError, "boom"):
            harness.ensure_image(harness.ALL_SERVERS["eloqkv"])

    def test_image_details_parses_inspect_output_and_is_best_effort(self) -> None:
        ok = subprocess.CompletedProcess([], 0, "sha256:abc\tlinux/amd64\n", "")
        with mock.patch.object(harness, "_docker", return_value=ok):
            self.assertEqual(harness._image_details("img"), {"id": "sha256:abc", "platform": "linux/amd64"})
        with mock.patch.object(harness, "_docker", return_value=subprocess.CompletedProcess([], 1, "", "no")):
            self.assertIsNone(harness._image_details("img"))
        with mock.patch.object(harness, "_docker", side_effect=FileNotFoundError("docker")):
            self.assertIsNone(harness._image_details("img"))

    def test_pinned_matrix_profiles_and_capabilities(self) -> None:
        servers = harness.ALL_SERVERS
        self.assertEqual(set(servers), {"kvrocks", "redis", "valkey", "garnet", "eloqkv", "lavik"})
        for name, spec in servers.items():
            self.assertIn(harness.DURABLE_PROFILE[name], spec.profiles, name)
        self.assertEqual(set(servers["garnet"].profiles), {"aof-wait-tx", "aof-wait-notx", "aof-async-tx", "aof-wait-tier"})
        self.assertFalse(servers["kvrocks"].supports_acl)
        self.assertFalse(servers["kvrocks"].supports_waitaof)
        self.assertEqual(servers["garnet"].acl_extra_args, ("--auth", "ACL"))
        self.assertFalse(servers["garnet"].supports_streams)
        self.assertTrue(servers["eloqkv"].supports_acid_tx)
        self.assertFalse(servers["redis"].supports_acid_tx)
        self.assertTrue(servers["redis"].supports_streams)

    def test_lavik_capabilities_and_security_opt(self) -> None:
        lavik = harness.ALL_SERVERS["lavik"]
        self.assertEqual(harness.DURABLE_PROFILE["lavik"], "direct")
        self.assertEqual(set(lavik.profiles), {"direct", "direct-default", "direct-lowram", "direct-2g"})
        self.assertEqual(lavik.security_opt, ("seccomp=unconfined",))
        self.assertFalse(lavik.supports_time)
        self.assertFalse(lavik.supports_lua_time)
        self.assertFalse(lavik.supports_acl)
        self.assertFalse(lavik.supports_waitaof)
        self.assertFalse(lavik.supports_acid_tx)
        self.assertTrue(lavik.supports_streams)
        self.assertTrue(lavik.supports_functions)
        # Defaults keep every other server's behaviour unchanged.
        self.assertTrue(harness.ALL_SERVERS["redis"].supports_time)
        self.assertEqual(harness.ALL_SERVERS["redis"].security_opt, ())

    def test_start_passes_each_security_opt(self) -> None:
        srv = harness.Server(harness.ALL_SERVERS["lavik"], "direct", run_id="r")
        srv.host_port = 1
        with mock.patch.object(harness, "_docker", return_value=subprocess.CompletedProcess([], 0, "", "")) as docker, \
                mock.patch.object(harness, "ensure_image"), \
                mock.patch.object(harness.Server, "_resolve_port"), \
                mock.patch.object(harness.Server, "wait_ready"):
            srv.start()
        run_args = next(c.args for c in docker.call_args_list if c.args and c.args[0] == "run")
        i = run_args.index("--security-opt")
        self.assertEqual(run_args[i + 1], "seccomp=unconfined")
        p = run_args.index("--platform")
        self.assertEqual(run_args[p + 1], "linux/amd64")

    def test_commit_survival_fails_when_commitaof_errors(self) -> None:
        from probes import server_semantics
        from resp import RespError

        class FakeConn:
            def __init__(self, commit_reply):
                self._commit_reply = commit_reply

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def call(self, *args):
                return "OK"

            def call_raw(self, *args):
                if args == ("COMMITAOF",):
                    return self._commit_reply
                if args == ("GET", "r410:kill:committed"):
                    return b"v1"
                return b"v2"

        class FakeSrv:
            def __init__(self, commit_reply):
                self._commit_reply = commit_reply

            def conn(self):
                return FakeConn(self._commit_reply)

            def kill9(self):
                pass

            def restart(self):
                pass

        class FakeCtx:
            def __init__(self, commit_reply):
                self._srv = FakeSrv(commit_reply)
                self.recorded = []

            def server(self, spec, profile):
                srv = self._srv

                class _CM:
                    def __enter__(self):
                        return srv

                    def __exit__(self, *exc):
                        return False

                return _CM()

            def record(self, req, srv, status, observed, **ev):
                self.recorded.append((req, status, observed, ev))

        fail_ctx = FakeCtx(RespError("ERR AOF disabled"))
        server_semantics._commit_survival(fail_ctx, harness.ALL_SERVERS["garnet"], "aof-wait-tx")
        self.assertEqual(fail_ctx.recorded[0][1], "FAIL")

        ok_ctx = FakeCtx("AOF file committed")
        server_semantics._commit_survival(ok_ctx, harness.ALL_SERVERS["garnet"], "aof-wait-tx")
        self.assertEqual(ok_ctx.recorded[0][1], "PASS")


@unittest.skipUnless(os.name == "posix" and os.environ.get("SFS1040_DOCKER_TESTS") == "1",
                     "set SFS1040_DOCKER_TESTS=1 to run Docker-backed cleanup tests")
class CleanupDuringStartupTest(unittest.TestCase):
    """A run that has created its labelled volume but not yet its container."""

    def _volume(self, role: str, pid: int) -> str:
        """Create a uniquely named labelled volume; only ever remove what this test created."""
        name = f"sfs1040-cleanup-test-{role}-{uuid.uuid4().hex[:12]}"
        self.assertFalse(self._exists(name), "unique test volume name already in use")
        labels = ["--label", "sfs1040.run=cleanup-test", "--label", f"sfs1040.pid={pid}",
                  "--label", f"sfs1040.host={socket.gethostname()}"]
        subprocess.run(["docker", "volume", "create", *labels, name], check=True, capture_output=True)
        self.addCleanup(subprocess.run, ["docker", "volume", "rm", name], capture_output=True)
        return name

    def _exists(self, name: str) -> bool:
        return subprocess.run(["docker", "volume", "inspect", name], capture_output=True).returncode == 0

    def test_cleanup_keeps_starting_runs_volume_and_removes_dead_owners(self) -> None:
        dead = subprocess.Popen([sys.executable, "-c", "pass"])
        dead.wait()
        live = self._volume("live", os.getpid())
        dead_vol = self._volume("dead", dead.pid)
        self.assertEqual(harness.cleanup_stale(), 0)
        self.assertTrue(self._exists(live))
        self.assertFalse(self._exists(dead_vol))


if __name__ == "__main__":
    unittest.main()
