"""Unit tests for the published-binary helpers in run_compat_matrix.py."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import tarfile
import tempfile
import unittest
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_compat_matrix as rcm  # noqa: E402


class CandidateLineTests(unittest.TestCase):
    def test_rolling_matrix_applies_to_03_line(self):
        self.assertTrue(rcm.requires_rolling_matrix("0.3.1"))
        self.assertFalse(rcm.requires_rolling_matrix("0.2.17"))

    def test_unsupported_line_fails(self):
        with self.assertRaisesRegex(ValueError, "unsupported candidate"):
            rcm.requires_rolling_matrix("0.4.0")


class HostKeyTests(unittest.TestCase):
    def test_normalizes_os_and_cpu_names(self) -> None:
        for plat, machine, expected in (
            ("win32", "AMD64", ("windows", "x86_64")),
            ("win32", "ARM64", ("windows", "aarch64")),
            ("linux", "x86_64", ("linux", "x86_64")),
            ("darwin", "arm64", ("macos", "aarch64")),
        ):
            with mock.patch.object(rcm.sys, "platform", plat), mock.patch.object(
                rcm.platform, "machine", return_value=machine
            ):
                self.assertEqual(rcm.host_key(), expected)

    def test_every_asset_matches_its_tag_and_host(self) -> None:
        for (tag, os_name, cpu), (name, digest) in rcm.PUBLISHED_ASSETS.items():
            self.assertIn(tag.removeprefix("v"), name)
            self.assertIn(cpu, name)
            self.assertIn({"windows": "windows", "linux": "linux", "macos": "darwin"}[os_name], name)
            self.assertEqual(len(digest), 64)


class DownloadRetryTests(unittest.TestCase):
    def test_public_retry_and_refusal(self):
        with mock.patch.object(urllib.request, "build_opener") as build, mock.patch.object(rcm.time, "sleep") as sleep:
            fetch = build.return_value.open
            fetch.side_effect = [urllib.error.HTTPError("url", 503, "busy", {}, None), io.BytesIO(b"ok")]
            self.assertEqual(rcm.public_release("v0.3.4"), b"ok")
            sleep.assert_called_once_with(5)
            fetch.side_effect = urllib.error.HTTPError("url", 403, "denied", {}, None)
            with self.assertRaisesRegex(ValueError, "403"):
                rcm.public_release("v0.3.4")
            self.assertEqual(fetch.call_count, 3)

    def test_refuse_untrusted_release_redirects(self):
        for url in ("http://github.com/path", "https://example.org/path"):
            with self.assertRaises(ValueError):
                rcm.GitHubRedirect().redirect_request(None, None, 302, "", {}, url)

    def test_retries_transient_failure_then_succeeds(self) -> None:
        failure = rcm.subprocess.CalledProcessError(1, ["gh"])
        with mock.patch.object(rcm.subprocess, "run", side_effect=[failure, None]) as run, mock.patch.object(
            rcm.time, "sleep"
        ) as sleep:
            rcm.download_release_asset(Path("."), "v0.2.4", "a.zip", Path("out"))
        self.assertEqual(run.call_count, 2)
        sleep.assert_called_once_with(rcm.DOWNLOAD_RETRY_DELAYS_SECONDS[0])

    def test_raises_after_bounded_attempts(self) -> None:
        failure = rcm.subprocess.CalledProcessError(1, ["gh"])
        with mock.patch.object(rcm.subprocess, "run", side_effect=failure) as run, mock.patch.object(
            rcm.time, "sleep"
        ):
            with self.assertRaises(rcm.subprocess.CalledProcessError):
                rcm.download_release_asset(Path("."), "v0.2.4", "a.zip", Path("out"))
        self.assertEqual(run.call_count, len(rcm.DOWNLOAD_RETRY_DELAYS_SECONDS) + 1)


class CachedArchiveTests(unittest.TestCase):
    def test_redownloads_partial_cached_archive_and_reverifies(self) -> None:
        exe = rcm.studiofs_exe_name()
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr(f"pkg/{exe}", b"published")
        good = buffer.getvalue()
        asset = ("a.zip", hashlib.sha256(good).hexdigest())
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            work_dir = repo / "target" / "sfs-1002-published" / "v9"
            work_dir.mkdir(parents=True)
            (work_dir / "a.zip").write_bytes(good[:10])  # left by an interrupted download

            def download(_repo: Path, _tag: str, name: str, out: Path) -> None:
                (out / name).write_bytes(good)

            with mock.patch.dict(rcm.PUBLISHED_ASSETS, {("v9", *rcm.host_key()): asset}), mock.patch.object(
                rcm, "download_release_asset", side_effect=download
            ) as fetch:
                cached = rcm.ensure_published_binary(repo, "v9", None, False)
            fetch.assert_called_once()
            self.assertEqual(cached.read_bytes(), b"published")

    def test_still_rejects_mismatch_after_fresh_download(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)

            def download(_repo: Path, _tag: str, name: str, out: Path) -> None:
                (out / name).write_bytes(b"tampered")

            with mock.patch.dict(rcm.PUBLISHED_ASSETS, {("v9", *rcm.host_key()): ("a.zip", "0" * 64)}), mock.patch.object(
                rcm, "download_release_asset", side_effect=download
            ) as fetch:
                with self.assertRaises(ValueError):
                    rcm.ensure_published_binary(repo, "v9", None, False)
            fetch.assert_called_once()


class ArchiveTests(unittest.TestCase):
    def test_reads_studiofs_from_zip_and_tar(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            zip_path = Path(tmp) / "a.zip"
            with zipfile.ZipFile(zip_path, "w") as zf:
                zf.writestr("pkg/studiofs.exe", b"win")
                zf.writestr("pkg/README.md", b"doc")
            self.assertEqual(rcm.read_archive_member(zip_path, "studiofs.exe"), b"win")

            tar_path = Path(tmp) / "a.tar.gz"
            with tarfile.open(tar_path, "w:gz") as tf:
                info = tarfile.TarInfo("pkg/bin/studiofs")
                info.size = 4
                tf.addfile(info, io.BytesIO(b"unix"))
            self.assertEqual(rcm.read_archive_member(tar_path, "studiofs"), b"unix")

    def test_rejects_archive_without_binary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            zip_path = Path(tmp) / "a.zip"
            with zipfile.ZipFile(zip_path, "w") as zf:
                zf.writestr("README.md", b"doc")
            with self.assertRaises(ValueError):
                rcm.read_archive_member(zip_path, "studiofs.exe")


@unittest.skipIf(sys.version_info < (3, 11), "mixed release mode uses tomllib")
class LockedRedbTests(unittest.TestCase):
    LOCK = """
[[package]]
name = "studiofs-cache"
dependencies = ["redb"]
[[package]]
name = "studiofs-meta"
dependencies = ["redb"]
[[package]]
name = "redb"
version = "4.4.0"
"""

    def test_resolves_one_version_for_every_production_crate(self) -> None:
        self.assertEqual(rcm.locked_redb(self.LOCK), "4.4.0")
        both = self.LOCK.replace('"redb"]', '"redb 5.0.0"]') + """
[[package]]
name = "redb"
version = "5.0.0"
"""
        self.assertEqual(rcm.locked_redb(both), "5.0.0")

    def test_rejects_disagreeing_or_ambiguous_crates(self) -> None:
        two = """
[[package]]
name = "redb"
version = "5.0.0"
"""
        split = self.LOCK.replace(
            'name = "studiofs-meta"\ndependencies = ["redb"]',
            'name = "studiofs-meta"\ndependencies = ["redb 5.0.0"]',
        ).replace('"redb"]', '"redb 4.4.0"]') + two
        with self.assertRaisesRegex(ValueError, "different redb versions"):
            rcm.locked_redb(split)
        ambiguous = self.LOCK.replace(
            'name = "studiofs-meta"\ndependencies = ["redb"]',
            'name = "studiofs-meta"\ndependencies = ["redb 4.4.0", "redb 5.0.0"]',
        ).replace('"redb"]', '"redb 4.4.0"]') + two
        with self.assertRaisesRegex(ValueError, "cargo metadata"):
            rcm.locked_redb(ambiguous)


class WorkspaceRedbTests(unittest.TestCase):
    @staticmethod
    def metadata(edges: dict[str, list[tuple[str, str | None]]]) -> dict:
        packages = [
            {"id": "redb4", "name": "redb", "version": "4.4.0"},
            {"id": "redb5", "name": "redb", "version": "5.0.0"},
        ] + [{"id": name, "name": name} for name in edges]
        return {
            "packages": packages,
            "workspace_members": list(edges),
            "resolve": {
                "nodes": [
                    {
                        "id": name,
                        "deps": [{"pkg": pkg, "dep_kinds": [{"kind": kind}]} for pkg, kind in deps],
                    }
                    for name, deps in edges.items()
                ]
            },
        }

    def test_ignores_dev_only_redb_pins(self) -> None:
        metadata = self.metadata({
            "studiofs-cache": [("redb5", None)],
            "studiofs-meta": [("redb5", None), ("redb4", "dev")],
            "studiofs-test-support": [("redb5", None)],
        })
        self.assertEqual(rcm.workspace_redb(metadata), "5.0.0")

    def test_rejects_split_or_missing_production_redb(self) -> None:
        split = self.metadata({
            "studiofs-cache": [("redb5", None)],
            "studiofs-meta": [("redb4", None)],
        })
        with self.assertRaisesRegex(ValueError, "one non-dev redb"):
            rcm.workspace_redb(split)
        build_only = self.metadata({
            "studiofs-cache": [("redb5", None)],
            "studiofs-meta": [("redb5", None)],
            "studiofs-tool": [("redb4", "build")],
        })
        with self.assertRaisesRegex(ValueError, "one non-dev redb"):
            rcm.workspace_redb(build_only)
        missing = self.metadata({"studiofs-cache": [("redb5", None)]})
        with self.assertRaisesRegex(ValueError, "missing"):
            rcm.workspace_redb(missing)

    def test_current_workspace_resolves_one_redb_5(self) -> None:
        import subprocess

        repo = Path(__file__).resolve().parents[2]
        try:
            raw = subprocess.check_output(
                ["cargo", "metadata", "--locked", "--format-version", "1"], cwd=repo
            )
        except (FileNotFoundError, subprocess.CalledProcessError) as error:
            self.skipTest(f"cargo metadata unavailable: {error}")
        self.assertTrue(rcm.workspace_redb(json.loads(raw)).startswith("5."))


@unittest.skipIf(sys.version_info < (3, 11), "mixed release mode uses tomllib")
class MixedPairTests(unittest.TestCase):
    def test_dual_redb_lock_requires_pinned_release(self):
        commit = "b4e2327c12dae232e92c3f31b35f7f37701fe451"
        lock = "f5649770d3e89e38c8062ab58892d90239736591ddf61f47ee67821227c51fbb"
        self.assertEqual(rcm.redb_028(commit, lock), "5.0.0")
        for args in [(commit, "0"*64), ("0"*40, lock)]:
            with self.assertRaises(ValueError):
                rcm.redb_028(*args)

    def test_provenance_uses_the_workspace_manifest_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            (repo / "Cargo.toml").write_text(
                '[workspace.package]\nversion = "0.2.17"\n', encoding="utf-8"
            )
            baseline = repo / "published" / "bin" / rcm.studiofs_exe_name()
            candidate = repo / "target" / "debug" / rcm.studiofs_exe_name()
            for binary, contents in ((baseline, b"published"), (candidate, b"workspace")):
                binary.parent.mkdir(parents=True)
                binary.write_bytes(contents)
            lock = LockedRedbTests.LOCK.encode()
            build_info = {
                "source_commit": "baseline-commit",
                "cargo_lock_sha256": hashlib.sha256(lock).hexdigest(),
                "binary_sha256": rcm.sha256_file(baseline),
            }
            with (
                mock.patch.object(rcm, "host_key", return_value=("macos", "aarch64")),
                mock.patch.object(rcm, "ensure_published_binary", return_value=baseline) as fetch,
                mock.patch.object(rcm, "read_archive_member", return_value=json.dumps(build_info)),
                mock.patch.object(rcm.subprocess, "run"),
                mock.patch.object(rcm.subprocess, "check_output", side_effect=[
                    b"baseline-commit\n", lock, b"{}", b"candidate-commit\n", b"",
                ]),
                mock.patch.object(rcm, "workspace_redb", return_value="5.0.0"),
            ):
                actual_baseline, provenance = rcm.mixed_pair_inputs(repo)
            fetch.assert_called_once_with(
                repo, "v0.2.5", None, False, asset=rcm.PUBLISHED_ASSETS[("v0.2.5", "macos", "aarch64")]
            )
            self.assertEqual(actual_baseline, baseline)
            self.assertEqual(provenance["candidate_release"], "0.2.17")

    def test_mixed_flags_share_locked_build_requirement(self) -> None:
        for flag in ("--mixed-baseline-workspace", "--mixed-025-026"):
            with self.subTest(flag=flag):
                with (
                    mock.patch.object(sys, "argv", ["run_compat_matrix.py", flag, "--skip-build"]),
                    mock.patch.object(rcm, "mixed_pair_inputs") as prepare,
                    mock.patch("sys.stderr", new_callable=io.StringIO) as stderr,
                    self.assertRaises(SystemExit) as caught,
                ):
                    rcm.main()
                prepare.assert_not_called()
                self.assertEqual(caught.exception.code, 2)
                self.assertIn("builds the candidate from the current locked workspace", stderr.getvalue())


@unittest.skipIf(sys.version_info < (3, 11), "mixed release mode uses tomllib")
class ForwardGateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name)
        self.workspace("0.3.4")
        candidate = self.repo / "target/debug/studiofs"
        candidate.parent.mkdir(parents=True)
        candidate.write_bytes(b"candidate")
        successor = self.repo / "target/test-successor/debug/studiofs"
        successor.parent.mkdir(parents=True)
        successor.write_bytes(b"successor")
        self.manifest = self.repo / "target/test-successor/manifest.json"
        self.manifest.write_text(json.dumps({
            "verified": True, "source_dirty": False, "source_commit": "head",
            "binary": "target/test-successor/debug/studiofs",
            "binary_sha256": rcm.sha256_file(successor),
            "baseline_binary": "target/debug/studiofs",
            "baseline_binary_sha256": rcm.sha256_file(candidate),
        }))
        self.lock = LockedRedbTests.LOCK.replace('"redb"]', '"redb 5.0.1"]', 1).replace(
            '"redb"]', '"redb 4.4.0", "redb 5.0.1"]'
        ) + '\n[[package]]\nname = "redb"\nversion = "5.0.1"\n'
        self.lookups = []
        self.executed = []
        self.missing = None
        self.draft = False
        self.prerelease = False
        self.bad_checksum = False
        self.omit_valkey = False
        self.builds = []
        self.enterContext(mock.patch.object(rcm, "__file__", str(self.repo / "tools/test_successor/run_compat_matrix.py")))
        self.enterContext(mock.patch.object(rcm, "host_key", return_value=("windows", "x86_64")))
        self.enterContext(mock.patch.object(rcm, "studiofs_exe_name", return_value="studiofs"))
        self.enterContext(mock.patch.object(rcm, "libfuse3_soname_shim", return_value=None))
        self.enterContext(mock.patch.object(urllib.request, "build_opener", return_value=mock.Mock(open=self.open_url)))
        self.enterContext(mock.patch.object(rcm.subprocess, "check_output", side_effect=self.output))
        self.enterContext(mock.patch.object(rcm.subprocess, "run", side_effect=self.run_command))

    def workspace(self, release):
        (self.repo / "Cargo.toml").write_text(f'[workspace.package]\nversion = "{release}"\n')

    def open_url(self, url, timeout):
        prefix = "https://api.github.com/repos/valandreev/studiofs-cli/releases/tags/"
        if url.startswith(prefix):
            tag = url.removeprefix(prefix)
            self.lookups.append(tag)
            if tag == self.missing:
                raise urllib.error.HTTPError(url, 404, "missing", {}, None)
            name = f"studiofs-{tag[1:]}-x86_64-pc-windows.zip"
            info = {"source_commit": tag, "version": tag[1:], "binary_sha256": hashlib.sha256(tag.encode()).hexdigest(),
                    "cargo_lock_sha256": hashlib.sha256(self.lock.encode()).hexdigest()}
            data = io.BytesIO()
            with zipfile.ZipFile(data, "w") as archive:
                archive.writestr("studiofs", tag.encode())
                archive.writestr("BUILD-INFO.json", json.dumps(info))
            self.archive = data.getvalue()
            digest = "0" * 64 if self.bad_checksum else hashlib.sha256(self.archive).hexdigest()
            self.checksum = f"{digest}  {name}\n".encode()
            return io.BytesIO(json.dumps({"tag_name": tag, "draft": self.draft, "prerelease": self.prerelease,
                                          "assets": [{"name": name}, {"name": name + ".sha256"}]}).encode())
        name = self.checksum.decode().split()[1]
        asset = f"https://github.com/valandreev/studiofs-cli/releases/download/{self.lookups[-1]}/{name}"
        self.assertIn(url, (asset, asset + ".sha256"))
        return io.BytesIO(self.archive if url == asset else self.checksum)

    def output(self, cmd, **kwargs):
        if cmd[:2] == ["cargo", "metadata"]:
            return json.dumps(WorkspaceRedbTests.metadata({
                "studiofs-cache": [("redb5", None)], "studiofs-meta": [("redb5", None)],
            })).encode()
        if cmd[:2] == ["git", "rev-parse"]:
            return cmd[2].split("^")[0].removeprefix("refs/tags/").replace("HEAD", "head").encode()
        if cmd[:2] == ["git", "show"]:
            return self.lock.encode()
        if cmd[:2] == ["git", "status"]:
            return b""
        self.fail(cmd)

    def run_command(self, cmd, **kwargs):
        if cmd[1] == "backend-matrix":
            inputs = json.loads(kwargs["env"][rcm.MIXED_RELEASE_INPUTS_ENV])
            self.executed.append(inputs["baseline_tag"])
            prefix = cmd[cmd.index("--run-id-prefix") + 1]
            root = self.repo / cmd[cmd.index("--root") + 1]
            rows = []
            for backend, count in [("postgres", 4), ("valkey", 3)]:
                if self.omit_valkey and backend == "valkey":
                    continue
                directory = root / f"{prefix}-{backend}" / "artifacts/scenarios/mounted-forward-compat-matrix"
                directory.mkdir(parents=True)
                (directory / "mixed-release-final-tree.json").write_text("{}")
                (directory / "forward-compat-matrix.json").write_text(json.dumps({
                    "passed": True, "source_commit": "head",
                    "mixed_release": {"binaries": inputs, "backend": backend},
                    "summary": dict(total_cells=count, passed=count, failed=0, skipped=0),
                }))
                rows.append(dict(backend=backend, status="passed", executed=1))
            (root / f"{prefix}-backend-matrix.json").write_text(json.dumps(dict(status="passed", backends=rows)))
        elif cmd[0] in ("cargo", sys.executable):
            self.builds.append(cmd)
        else:
            self.fail(cmd)
        return rcm.subprocess.CompletedProcess(cmd, 0)

    def gate(self, *args):
        with mock.patch.object(sys, "argv", ["matrix", *args]):
            return rcm.main()

    def test_crash_defaults_to_synthetic_even_with_legacy_environment(self):
        legacy = {"STUDIOFS_E2E_V024_BIN", "STUDIOFS_E2E_V022_BIN", "STUDIOFS_E2E_REQUIRE_V024"}
        with (
            mock.patch.object(rcm, "download_release_asset", side_effect=AssertionError("legacy download")),
            mock.patch.dict(rcm.os.environ, dict.fromkeys(legacy, "stale")),
            mock.patch.object(rcm.subprocess, "run", return_value=rcm.subprocess.CompletedProcess([], 0)) as run,
        ):
            self.assertEqual(self.gate("--skip-build", "--crash-rollback"), 0)
        run.assert_called_once()
        env = run.call_args.kwargs["env"]
        self.assertEqual(env["STUDIOFS_E2E_CRASH_ROLLBACK"], "1")
        self.assertFalse(legacy.intersection(env))

    def test_explicit_legacy_paths(self):
        binary = str(self.repo / "target/debug/studiofs")
        with mock.patch.object(rcm.subprocess, "run", return_value=rcm.subprocess.CompletedProcess([], 0)) as run:
            self.assertEqual(self.gate("--skip-build", "--crash-rollback", "--v024-bin", binary,
                                       "--v022-bin", binary), 0)
        env = run.call_args.kwargs["env"]
        self.assertEqual(env["STUDIOFS_E2E_V024_BIN"], binary)
        self.assertEqual(env["STUDIOFS_E2E_V022_BIN"], str(Path(binary).resolve()))

    def test_opt_in_download_respects_skip(self):
        binary = self.repo / "target/debug/studiofs"
        with (
            mock.patch.object(rcm, "ensure_published_binary", side_effect=lambda repo, tag, path, skip:
                              None if skip else binary),
            mock.patch.object(rcm.subprocess, "run", return_value=rcm.subprocess.CompletedProcess([], 0)) as run,
        ):
            self.assertEqual(self.gate("--skip-build", "--crash-rollback", "--include-legacy", "--skip-v022"), 0)
        env = run.call_args.kwargs["env"]
        self.assertEqual(env["STUDIOFS_E2E_V024_BIN"], str(binary))
        self.assertNotIn("STUDIOFS_E2E_V022_BIN", env)

    def test_public_patch_needs_no_gh(self):
        self.workspace("0.3.5")
        self.assertEqual(self.gate("--release-forward", "--skip-build"), 0)
        self.assertEqual(self.executed, ["v0.3.0", "v0.3.4"])

    def test_exact_stable_sources_on_both_backends(self):
        for patch, tags in [(1, ["v0.3.0"]), (2, ["v0.3.0", "v0.3.1"]), (3, ["v0.3.0", "v0.3.2"]),
                            (4, ["v0.3.0", "v0.3.3"]), (12, ["v0.3.0", "v0.3.11"])]:
            with self.subTest(patch=patch):
                self.workspace(f"0.3.{patch}")
                self.lookups.clear()
                self.executed.clear()
                self.assertEqual(self.gate("--mixed-baseline-workspace", "--run-id", f"p{patch}"), 0)
                self.assertEqual(self.lookups, tags)
                self.assertEqual(self.executed, tags)

    def test_release_forward_reuses_verified_build_only(self):
        self.assertEqual(self.gate("--release-forward", "--skip-build"), 0)
        self.assertEqual(self.executed, ["v0.3.0", "v0.3.3"])
        self.assertEqual(self.builds, [])
        (self.repo / "target/debug/studiofs").write_bytes(b"stale")
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.gate("--release-forward", "--skip-build", "--run-id", "stale")

    def test_missing_previous_release_has_no_fallback(self):
        self.missing = "v0.3.3"
        with self.assertRaisesRegex(ValueError, "v0.3.3"):
            self.gate("--mixed-baseline-workspace")
        self.assertEqual(self.lookups, ["v0.3.0", "v0.3.3"])
        self.assertEqual(self.executed, [])

    def test_initial_release_has_no_automatic_published_pair(self):
        self.assertEqual(rcm.forward_tags("0.3.0"), ())
        self.assertEqual(rcm.forward_tags("0.3.0", mixed=True), ("v0.2.5", "v0.2.8"))
        self.assertEqual(rcm.forward_tags("0.2.17", mixed=True), ("v0.2.5",))

    def test_rejects_unpublished_sources_and_bad_checksum(self):
        for self.draft, self.prerelease in [(True, False), (False, True)]:
            with self.assertRaisesRegex(ValueError, "v0.3.0"):
                self.gate("--mixed-baseline-workspace")
        self.prerelease = False
        self.bad_checksum = True
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            self.gate("--mixed-baseline-workspace")
        self.assertEqual(self.executed, [])

    def test_manual_migration_selects_only_028(self):
        def inputs(repo, tag):
            self.assertEqual(tag, "v0.2.8")
            return repo / "published", dict(candidate_commit="head", candidate_dirty=False,
                                            candidate_release="0.3.4", baseline_tag=tag,
                                            candidate_sha256=rcm.sha256_file(repo / "target/debug/studiofs"))
        with mock.patch.object(rcm, "mixed_pair_inputs", side_effect=inputs):
            self.assertEqual(self.gate("--historical-028"), 0)
        self.assertEqual(self.executed, ["v0.2.8"])

    def test_requires_valkey_evidence(self):
        self.omit_valkey = True
        with mock.patch("sys.stderr", new_callable=io.StringIO) as stderr:
            self.assertEqual(self.gate("--mixed-baseline-workspace"), 1)
        self.assertIn("v0.3.0", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
