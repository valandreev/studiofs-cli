"""Unit tests for tools/release/e2e_gate.py summary and step commands."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e2e_gate  # noqa: E402


def gate_args(**overrides) -> argparse.Namespace:
    values = {"root": "target/e2e-runs", "platform": "auto", "retain": "on-failure", "port_range": None, "timeout": None}
    values.update(overrides)
    return argparse.Namespace(**values)


class StepCommandTests(unittest.TestCase):
    def test_scenarios_step_runs_release_gate_selector_with_release_binary(self) -> None:
        cmd = e2e_gate.step_command("scenarios", gate_args(timeout="30m"), "p-scenarios")
        self.assertEqual(cmd[1:4], ["run", "--scenario", "release-gate"])
        self.assertIn(str(Path("target") / "release" / f"studiofs{e2e_gate.EXE}"), cmd[cmd.index("--studiofs-bin") + 1])
        self.assertEqual(cmd[cmd.index("--timeout") + 1], "30m")
        self.assertEqual(cmd[cmd.index("--run-id") + 1], "p-scenarios")

    def test_valkey_step_runs_valkey_only_scenarios_on_a_valkey_run(self) -> None:
        cmd = e2e_gate.step_command("valkey", gate_args(), "p-valkey")
        self.assertEqual(cmd[cmd.index("--scenario") + 1], "mounted-metadata-access-revocation-valkey")
        self.assertEqual(cmd[cmd.index("--meta-backend") + 1], "valkey")
        self.assertEqual(cmd[cmd.index("--infra") + 1], "compose")
        self.assertIn("valkey", e2e_gate.SCENARIO_STEPS)

    def test_matrix_steps_skip_build_and_only_crash_injects_faults(self) -> None:
        forward = e2e_gate.step_command("forward", gate_args(), "p-forward")
        crash = e2e_gate.step_command("crash", gate_args(), "p-crash")
        self.assertIn("--skip-build", forward)
        self.assertIn("--release-forward", forward)
        self.assertNotIn("--release-forward", crash)
        self.assertNotIn("--crash-rollback", forward)
        self.assertIn("--crash-rollback", crash)
        self.assertNotIn("--timeout", forward)


class BuildTests(unittest.TestCase):
    def test_cargo_builds_pin_the_repo_target_dir_step_commands_read(self) -> None:
        calls = []
        with mock.patch.object(e2e_gate, "run", lambda cmd: calls.append(cmd) or 0):
            e2e_gate.build()
        cargo = [cmd for cmd in calls if cmd[0] == "cargo"]
        self.assertEqual(len(cargo), 2)
        for cmd in cargo:
            self.assertEqual(cmd[cmd.index("--target-dir") + 1], str(e2e_gate.REPO / "target"))


class RepeatTests(unittest.TestCase):
    def test_single_run_keeps_plain_run_ids_and_repeats_are_numbered(self) -> None:
        self.assertEqual(e2e_gate.run_id_for("p", "forward", 1, 1), "p-forward")
        self.assertEqual(e2e_gate.run_id_for("p", "forward", 3, 10), "p-r3-forward")

    def test_failed_iteration_stops_the_loop(self) -> None:
        outcomes = iter([0, 0, 1, 0])  # iteration 2's scenarios step fails
        calls = []

        def fake_run(cmd: list[str]) -> int:
            calls.append(cmd)
            return next(outcomes)

        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(
            sys, "argv", ["e2e_gate.py", "--scenarios-only", "--skip-build", "--repeat", "10", "--root", tmp]
        ), mock.patch.object(e2e_gate.shutil, "which", return_value="x"), mock.patch.object(
            e2e_gate.subprocess, "run", return_value=mock.Mock(returncode=0)
        ), mock.patch.object(e2e_gate, "git", return_value=""), mock.patch.object(e2e_gate, "run", fake_run):
            self.assertEqual(e2e_gate.main(), 1)
            summary = json.loads(next(Path(tmp).glob("*-summary.json")).read_text(encoding="utf-8"))

        self.assertEqual([r["step"] for r in summary["steps"]], ["scenarios", "valkey"] * 2)
        self.assertEqual(len(calls), 4)
        self.assertEqual(summary["iterations_run"], 2)
        self.assertEqual([r["passed"] for r in summary["steps"]], [True, True, False, True])

    def test_cleanup_removes_passed_iterations_and_keeps_the_last(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:

            def fake_run(cmd: list[str]) -> int:
                run_dir = Path(tmp) / cmd[cmd.index("--run-id") + 1]
                (run_dir / "artifacts").mkdir(parents=True)
                (run_dir / "report.json").write_text(json.dumps({"status": "passed", "scenarios": []}), encoding="utf-8")
                return 0

            argv = ["e2e_gate.py", "--scenarios-only", "--skip-build", "--repeat", "3", "--cleanup", "--root", tmp]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(
                e2e_gate.shutil, "which", return_value="x"
            ), mock.patch.object(e2e_gate.subprocess, "run", return_value=mock.Mock(returncode=0)), mock.patch.object(
                e2e_gate, "git", return_value=""
            ), mock.patch.object(e2e_gate, "run", fake_run):
                self.assertEqual(e2e_gate.main(), 0)
            remaining = sorted(p.name for p in Path(tmp).iterdir() if p.is_dir())
            summary = json.loads(next(Path(tmp).glob("*-summary.json")).read_text(encoding="utf-8"))

        self.assertEqual(len(remaining), 2)
        self.assertTrue(all("-r3-" in name for name in remaining))
        self.assertEqual([r.get("cleaned") for r in summary["steps"]], [True] * 4 + [None] * 2)
        self.assertTrue(all("report" not in r for r in summary["steps"][:4]))
        self.assertTrue(all("report" in r for r in summary["steps"][4:]))

    def test_cleanup_keeps_a_run_dir_that_still_holds_a_mount(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mount = Path(tmp) / "p-r1-scenarios" / "artifacts" / "mnt"
            mount.mkdir(parents=True)
            result = {"run_id": "p-r1-scenarios", "report": "x"}
            with mock.patch.object(e2e_gate.os.path, "ismount", side_effect=lambda p: Path(p) == mount), mock.patch.object(
                sys, "stderr"
            ):
                e2e_gate.clean_passed_run(result, Path(tmp))
            self.assertTrue(mount.is_dir())
        self.assertEqual(result, {"run_id": "p-r1-scenarios", "report": "x", "cleaned": False})

    def test_cleanup_requires_repeat(self) -> None:
        with mock.patch.object(sys, "argv", ["e2e_gate.py", "--cleanup"]), mock.patch.object(
            sys, "stderr"
        ), self.assertRaises(SystemExit) as raised:
            e2e_gate.main()
        self.assertEqual(raised.exception.code, 2)

    def test_scenarios_only_rejects_explicit_steps(self) -> None:
        with mock.patch.object(sys, "argv", ["e2e_gate.py", "--scenarios-only", "--step", "crash"]), mock.patch.object(
            sys, "stderr"
        ), self.assertRaises(SystemExit) as raised:
            e2e_gate.main()
        self.assertEqual(raised.exception.code, 2)

    def test_repeat_must_be_positive(self) -> None:
        self.assertEqual(e2e_gate.positive_int("10"), 10)
        with self.assertRaises(argparse.ArgumentTypeError):
            e2e_gate.positive_int("0")


class SummarizeTests(unittest.TestCase):
    def test_published_forward_reports_count_all_backends_and_require_completion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "p-forward"
            self.assertFalse(e2e_gate.summarize("forward", run_dir, 1).get("complete", True))
            for tag in ("030", "033"):
                for backend, count in (("postgres", 4), ("valkey", 3)):
                    path = run_dir / f"p-forward-{tag}-{backend}" / e2e_gate.MATRIX_ARTIFACT
                    path.parent.mkdir(parents=True)
                    summary = dict(total_cells=count, passed=count, failed=0, skipped=0)
                    path.write_text(json.dumps({"summary": summary}), encoding="utf-8")
            result = e2e_gate.summarize("forward", run_dir, 0)
            self.assertEqual(result["matrix"], dict(total_cells=14, passed=14, failed=0, skipped=0))
            self.assertEqual(len(result["runs"]), 4)
            self.assertTrue(result["complete"])
            self.assertFalse(e2e_gate.summarize("forward", run_dir, 1)["complete"])

    def test_reports_failed_and_skipped_scenarios_and_incomplete_matrix(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / "p-forward"
            (run_dir / e2e_gate.MATRIX_ARTIFACT).parent.mkdir(parents=True)
            report = {
                "status": "failed",
                "scenarios": [
                    {"name": "a", "status": "passed"},
                    {"name": "b", "status": "failed", "error": "boom"},
                    {"name": "c", "status": "skipped", "error": "needs macOS"},
                ],
            }
            (run_dir / "report.json").write_text(json.dumps(report), encoding="utf-8")
            matrix = {"summary": {"total_cells": 8, "passed": 7, "failed": 0, "skipped": 1}}
            (run_dir / e2e_gate.MATRIX_ARTIFACT).write_text(json.dumps(matrix), encoding="utf-8")

            result = e2e_gate.summarize("forward", run_dir, 1)

        self.assertFalse(result["passed"])
        self.assertEqual(result["scenarios"], 3)
        self.assertEqual(result["failed"], [{"name": "b", "error": "boom"}])
        self.assertEqual(result["skipped"], [{"name": "c", "error": "needs macOS"}])
        self.assertFalse(result["complete"])

    def test_missing_run_dir_still_reports_exit_code(self) -> None:
        result = e2e_gate.summarize("crash", Path(tempfile.gettempdir()) / "no-such-gate-run", 2)
        self.assertEqual(result, {"step": "crash", "run_id": "no-such-gate-run", "exit_code": 2, "passed": False})


class QualificationTests(unittest.TestCase):
    def test_plan_is_explicit_and_read_only(self):
        import subprocess
        cli = [sys.executable, "-B", str(Path(__file__).with_name("qa.py"))]
        self.assertNotEqual(subprocess.run(cli, capture_output=True).returncode, 0)
        result = subprocess.run(cli + ["plan"], capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads(result.stdout)
        self.assertEqual(list(plan), ["release", "fmt", "docs", "clippy", "check", "ordinary",
                                      "backend", "ignored", "pairs", "final"])
        expected = {
            "release": "cargo build --release --locked",
            "fmt": "cargo fmt --all -- --check",
            "docs": "cargo clippy --workspace --all-targets --locked -- -W missing-docs",
            "clippy": "cargo clippy --workspace --all-targets --locked -- -D warnings",
            "check": "cargo check --workspace --locked",
            "ordinary": "cargo test --workspace --all-targets --locked -- --nocapture",
            "ignored": "cargo test --workspace --all-targets --locked -- --ignored --nocapture --test-threads=1",
        }
        for stage, command in expected.items():
            with self.subTest(stage=stage):
                self.assertEqual(plan[stage], command.split())
        self.assertIn("--cleanup", plan["pairs"])
        self.assertEqual(plan["pairs"][plan["pairs"].index("--repeat") + 1], "4")
        self.assertNotIn("--scenarios-only", plan["final"])

    def test_checkpoint_survives_interruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            def simulate(cmd):
                run = Path(tmp) / cmd[cmd.index("--run-id") + 1]
                if "-r2-" in run.name:
                    raise KeyboardInterrupt
                run.mkdir()
                rows = [dict(name="ok", status="passed"),
                        dict(name="mac", status="skipped", skip_kind="unsupported_platform")]
                (run / "report.json").write_text(json.dumps(dict(status="passed", scenarios=rows)))
                return 0

            argv = ["gate", "--root", tmp, "--scenarios-only", "--skip-build", "--repeat", "4",
                    "--cleanup", "--checkpoint", "--run-id-prefix", "qa"]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(e2e_gate.shutil, "which", return_value="x"), \
                    mock.patch.object(e2e_gate.subprocess, "run", return_value=mock.Mock(returncode=0)), \
                    mock.patch.object(e2e_gate, "git", return_value=""), mock.patch.object(e2e_gate, "run", simulate), \
                    mock.patch.object(e2e_gate.os, "fsync") as sync:
                with self.assertRaises(KeyboardInterrupt):
                    e2e_gate.main()
            data = json.loads((Path(tmp) / "qa-progress.json").read_bytes())
            self.assertEqual(sync.call_count, 2 if e2e_gate.os.name == "posix" else 1)
            self.assertEqual(len(data["steps"]), 2)
            self.assertEqual(data["steps"][0]["skipped"][0]["kind"], "unsupported_platform")

    def test_checkpoint_failure_preserves_reports_and_previous_progress(self):
        for point in ("before", "write", "replace", "mount", "timed_out", "missing", "failed"):
            with self.subTest(point=point), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                progress = root / "qa-progress.json"
                argv = ["gate", "--root", tmp, "--scenarios-only", "--skip-build", "--repeat", "4",
                        "--cleanup", "--checkpoint", "--run-id-prefix", "qa"]

                def simulate(cmd):
                    run = root / cmd[cmd.index("--run-id") + 1]
                    run.mkdir()
                    if "-r2-" in run.name:
                        if point == "before":
                            (root / "qa-progress.tmp").touch()
                        if point == "missing":
                            return 0
                    status = point if point in ("timed_out", "failed") and "-r2-" in run.name else "passed"
                    report = dict(status="passed", scenarios=[dict(name="ok", status=status)])
                    (run / "report.json").write_text(json.dumps(report))
                    return 0

                dump = json.dump

                def write(data, stream):
                    if point == "write" and progress.exists():
                        stream.write("{")
                        raise KeyboardInterrupt
                    dump(data, stream)

                replace = Path.replace

                def publish(src, dst):
                    if point == "replace" and progress.exists():
                        raise KeyboardInterrupt
                    return replace(src, dst)

                def mounted(path):
                    return point == "mount" and "-r2-" in path.name

                with mock.patch.object(sys, "argv", argv), mock.patch.object(Path, "replace", publish), \
                        mock.patch.object(json, "dump", write), \
                        mock.patch.object(e2e_gate.shutil, "which", return_value="x"), \
                        mock.patch.object(e2e_gate.subprocess, "run", return_value=mock.Mock(returncode=0)), \
                        mock.patch.object(e2e_gate, "git", return_value=""), mock.patch.object(e2e_gate, "run", simulate), \
                        mock.patch.object(e2e_gate, "contains_mount_point", mounted):
                    if point in ("before", "write", "replace"):
                        with self.assertRaises(FileExistsError if point == "before" else KeyboardInterrupt):
                            e2e_gate.main()
                        self.assertTrue(progress.with_suffix(".tmp").exists())
                    else:
                        self.assertEqual(e2e_gate.main(), 3 if point == "mount" else 1)
                self.assertEqual(json.loads(progress.read_bytes())["iterations_run"], 2 if point == "mount" else 1)
                self.assertEqual(len(list(root.glob("qa-r2-*"))), 2)
                self.assertFalse(list(root.glob("qa-r3-*")))

    def test_fixture_guards(self):
        import qa_fixture as qa
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            qa.fresh(root)
            for name in (".backend", ".env", ".env.bak"):
                (root / name).mkdir()
                with self.assertRaises(ValueError):
                    qa.fresh(root)
                (root / name).rmdir()
            for host in ("linux", "darwin", "win32"):
                with self.subTest(host=host), mock.patch.object(qa.os, "getuid", return_value=1000, create=True), \
                        self.assertRaises(ValueError):
                    qa.native(host, {}, root / ("long" * 32), None)

    def test_counts_reject_empty_and_failed(self):
        import qa
        for line in ("", "test result: ok. 0 passed; 0 failed; 1 ignored",
                     "test result: FAILED. 2 passed; 1 failed; 0 ignored"):
            with self.assertRaises(ValueError):
                qa.counts([line])
        self.assertEqual(qa.counts(["test result: ok. 2 passed; 0 failed; 1 ignored"])["passed"], 2)


    def test_entrypoint_recovery_and_refusals(self):
        for cleaned in (0, 1, 2, "blocked"):
            with self.subTest(cleaned=cleaned):
                self.check_recovery(cleaned)

    def check_recovery(self, cleaned):
        import contextlib
        import io
        import qa
        with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
            root = Path(tmp).resolve()
            stack.enter_context(mock.patch.object(qa, "TARGET", root / "target"))
            logs = qa.TARGET / "logs"
            with self.assertRaisesRegex(ValueError, "under repository target"):
                qa.main(["status", "--logs", str(root / "outside")])
            args = ["--logs", str(logs), "--tmp", str(root / "tmp"), "--fixture", "abcdef123456", "--qualified"]
            src = dict(head="h", tree="t")
            scope = dict(**src, fixture="sfsqa-abcdef123456", platform=sys.platform, tags=["v0.3.0", "v0.3.4"])
            stack.enter_context(mock.patch.object(qa, "preflight", return_value=scope))
            stack.enter_context(mock.patch.object(qa, "source", return_value=src))
            stack.enter_context(mock.patch.object(qa, "backend_identity", return_value={"id": 1}))
            output = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            calls = []

            def fake(cmd, stage, options, log):
                calls.append(stage)
                log.write(b"test result: ok. 5 passed; 0 failed; 2 ignored\n")
                if stage == "fmt" and calls.count(stage) == 1:
                    log.write(b"error: secret-do-not-print\n" * 40)
                    return 5
                if stage not in ("pairs", "final"):
                    return 0
                prefix = cmd[cmd.index("--run-id-prefix") + 1]
                steps = []
                partial = stage == "pairs" and calls.count(stage) == 1
                final = stage == "final"
                repeat = 1 if final else int(cmd[cmd.index("--repeat") + 1])
                self.assertEqual(repeat, 1 if final else (4 if partial else 2))
                if partial:
                    # Interrupt the actual gate around cleanup of the second pair.
                    clean = e2e_gate.clean_passed_run

                    def interrupt(row, directory):
                        if row["iteration"] == 2 and cleaned == "blocked":
                            return
                        if row["iteration"] == 2 and cleaned == 0:
                            raise KeyboardInterrupt
                        clean(row, directory)
                        if row["iteration"] == 2 and row["step"] == e2e_gate.SCENARIO_STEPS[cleaned - 1]:
                            raise KeyboardInterrupt

                    def scenario(command):
                        run = logs / "runs" / command[command.index("--run-id") + 1]
                        run.mkdir(parents=True)
                        report = dict(status="passed", scenarios=[dict(name="ok", status="passed")])
                        (run / "report.json").write_text(json.dumps(report))
                        return 0

                    with mock.patch.object(sys, "argv", cmd[2:] + ["--skip-build"]), \
                            mock.patch.object(e2e_gate.shutil, "which", return_value="x"), \
                            mock.patch.object(e2e_gate.subprocess, "run", return_value=mock.Mock(returncode=0)), \
                            mock.patch.object(e2e_gate, "git", side_effect=["h", ""]), \
                            mock.patch.object(e2e_gate, "run", scenario), \
                            mock.patch.object(e2e_gate, "clean_passed_run", interrupt):
                        return e2e_gate.main()
                for i in range(1, repeat + 1):
                    for step in (e2e_gate.STEPS if final else e2e_gate.SCENARIO_STEPS):
                        run = e2e_gate.run_id_for(prefix, step, i, repeat)
                        row = dict(run_id=run, step=step, iteration=i, passed=True, exit_code=0,
                                   status="passed", scenarios=2, failed=[], skipped=[], cleaned=i < repeat)
                        if step in ("forward", "crash"):
                            count = 14 if step == "forward" else 9
                            row.update(complete=True, matrix=dict(passed=count, total_cells=count, failed=0, skipped=0))
                            if step == "forward":
                                row["runs"] = {f"{run}-{tag}-{b}": dict(passed=n, total_cells=n, failed=0, skipped=0)
                                               for tag in ("030", "034") for b, n in (("postgres", 4), ("valkey", 3))}
                        steps.append(row)
                data = dict(source_commit="h", source_dirty=False, platform=scope["platform"], run_id_prefix=prefix,
                            steps=steps, iterations_run=i, repeat=repeat, passed=True, complete=True)
                directory = logs / "runs"
                directory.mkdir(exist_ok=True)
                path = directory / (prefix + "-summary.json")
                if final and calls.count(stage) == 1:
                    data["complete"] = False
                path.write_text(json.dumps(data))
                return 0

            stack.enter_context(mock.patch.object(qa, "launch", side_effect=fake))
            self.assertEqual(qa.main(["run", *args]), 1)
            self.assertEqual(calls, ["release", "fmt"])
            if sys.platform == "linux":
                self.assertTrue((root / "tmp" / f"studiofs-diagnostics-{qa.os.getuid()}").is_dir())
            self.assertNotIn("secret-do-not-print", output.getvalue())
            self.assertEqual(len(qa.load(logs)["attempts"][-1]["excerpt"]), 24)
            for key in ("head", "tree", "platform", "config"):
                with mock.patch.dict(scope, {key: "changed"}), self.assertRaises(ValueError):
                    qa.main(["resume", *args])
            self.assertEqual(qa.main(["resume", *args]), 1)
            self.assertEqual(calls[-1], "pairs")
            options = argparse.Namespace(logs=logs, fixture="abcdef123456", port=29000)
            interrupted = qa.load(logs)
            progress = next((logs / "runs").glob("*progress.json"))
            self.assertEqual(json.loads(progress.read_bytes())["iterations_run"], 2)
            retained = list(progress.parent.glob("*-r2-*"))
            self.assertEqual(len(retained), 2 if cleaned == "blocked" else 2 - cleaned)
            if cleaned == "blocked":
                self.assertIn("cleanup", interrupted["attempts"][-1]["reason"])
            if retained:
                with self.assertRaisesRegex(ValueError, "cleanup"):
                    qa.main(["resume", *args])
                for run in retained:
                    (run / "report.json").unlink()
                    run.rmdir()
            for key in ("head", "tree", "config"):
                with mock.patch.dict(scope, {key: "changed"}), self.assertRaises(ValueError):
                    qa.main(["resume", *args])
            pending = progress.with_suffix(".tmp")
            pending.touch()
            with self.assertRaises(ValueError):
                qa.position(options, interrupted)
            pending.unlink()
            for invalid in (False, True):
                with self.subTest(invalid=invalid):
                    state = qa.load(logs)
                    row = state["attempts"][-1]
                    row.update(status="failed", exit=1)
                    if invalid:
                        del row["proof"]
                        with self.assertRaises(ValueError):
                            qa.position(options, state)
                    else:
                        self.assertEqual(qa.position(options, state)[1], 0)
            self.assertEqual(qa.main(["resume", *args]), 1)
            self.assertEqual(calls[-1], "final")
            self.assertEqual(qa.main(["resume", *args]), 0)
            self.assertEqual(calls.count("backend"), 1)
            self.assertEqual(calls.count("pairs"), 2)
            self.assertEqual(qa.main(["status", "--logs", str(logs)]), 0)
            for path in (next(logs.glob("*-1.log")), next(logs.glob("*-0.log")), next((logs / "runs").glob("*progress.json")),
                         logs / "summary.json"):
                old = path.read_bytes()
                path.write_bytes(b"{}")
                with self.assertRaises((ValueError, KeyError)):
                    qa.main(["resume", *args])
                path.write_bytes(old)

    def test_ignored_uses_native_bridge_and_owned_endpoints(self):
        import qa
        options = argparse.Namespace(tmp=Path("/tmp/fixture"))
        with mock.patch.dict(qa.os.environ, {"STUDIOFS_S3_ENDPOINT": "foreign"}), \
                mock.patch.object(qa.subprocess, "run") as child:
            qa.launch(["cargo"], "ignored", options, None)
            env = child.call_args.kwargs["env"]
            self.assertEqual(env["STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS"], "1")
            self.assertTrue(env["STUDIOFS_S3_ENDPOINT"].startswith("http://127.0.0.1:"))
            self.assertEqual(env["CARGO_TARGET_DIR"], str(qa.TARGET))
            self.assertEqual(env["TMPDIR"], str(options.tmp))
            self.assertNotIn("COMPOSE_PROJECT_NAME", env)

    def test_fresh_valkey_init_records_observed_versions(self):
        import qa_fixture as f

        self.assertEqual(
            f.fresh_valkey_init(checkpoint=0, head=1, floor=0),
            {"checkpoint": 0, "head": 1, "floor": 0},
        )

    def test_fresh_valkey_init_reports_unexpected_versions(self):
        import qa_fixture as f

        unexpected = ((0, 0, 0), (1, 1, 0), (0, 2, 0), (0, -1, 0), (0, 1, 1), (0, True, 0))
        for checkpoint, head, floor in unexpected:
            with self.subTest(checkpoint=checkpoint, head=head, floor=floor):
                message = f"checkpoint={checkpoint} head={head} floor={floor}"
                with self.assertRaisesRegex(ValueError, message):
                    f.fresh_valkey_init(checkpoint=checkpoint, head=head, floor=floor)

    def test_linux_socket_budget_uses_owned_temp_not_cargo_target(self):
        import qa_fixture as f
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(f, "probe"), \
                mock.patch.object(f.os, "getuid", return_value=1000, create=True), \
                mock.patch.object(f.os, "access", return_value=True), mock.patch.object(f.shutil, "which", return_value="x"):
            binary = Path(directory) / "cli"
            binary.write_bytes(b"fixture")
            env = dict(STUDIOFS_V033_BIN=str(binary))
            suffix = "/studiofs-diagnostics-1000/sfsdiag-4294967295-0000000000000000.sock"
            tmp = Path("/" + "q" * (99 - len(suffix)))
            with mock.patch.object(f, "TARGET", Path("/" + "t" * 82)):
                f.native("linux", env, tmp, f.digest(binary))
            with mock.patch.object(f, "TARGET", Path("/t")), self.assertRaisesRegex(ValueError, "--tmp"):
                f.native("linux", env, Path(str(tmp)[:-1] + "é"), f.digest(binary))

    def test_native_simulation(self):
        import qa_fixture as f
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(f, "probe", return_value="RUNNING"), \
                mock.patch.object(f.os, "access", return_value=True), mock.patch.object(f.shutil, "which", return_value="x"):
            root = Path(tmp)
            binary = root / "cli"
            binary.write_bytes(b"test fixture")
            mount = root / "mount"
            mount.mkdir()
            env = dict(STUDIOFS_V033_BIN=str(binary), STUDIOFS_E2E_MOUNT_ROOT=str(mount),
                       STUDIOFS_WINFSP_TEST_MOUNT_POINT="Z:")
            with mock.patch.object(f.os, "getuid", return_value=1000, create=True), \
                    mock.patch.object(Path, "is_dir", return_value=True):
                for host in ("linux", "darwin", "win32"):
                    f.native(host, env, Path("/t"), f.digest(binary))
                with self.assertRaises(ValueError):
                    f.native("linux", env, Path("/t"), "wrong")

    def test_mac_mount_root_after_pair(self):
        import qa_fixture as f
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(f.os, "access", return_value=True):
            root = Path(tmp)
            mount = root / "mount"
            volume = mount / "client" / "volume"
            volume.mkdir(parents=True)
            binary = root / "cli"
            binary.write_bytes(b"fixture")
            env = dict(STUDIOFS_V033_BIN=str(binary), STUDIOFS_E2E_MOUNT_ROOT=str(mount))
            args = ("darwin", env, root, f.digest(binary))
            with self.assertRaises(ValueError):
                f.native(*args)
            with mock.patch.object(Path, "is_dir", return_value=True):
                f.native(*args, resume=True)
                with mock.patch.object(f.os.path, "ismount", side_effect=lambda p: Path(p) == volume), \
                        self.assertRaises(ValueError):
                    f.native(*args, resume=True)
            (volume / "unexpected").touch()
            with self.assertRaises(ValueError):
                f.native(*args, resume=True)

    def test_no_implicit_fixture_reuse(self):
        import qa_fixture as f
        with mock.patch.object(f, "probe", side_effect=lambda *args: "foreign" if "name=" in str(args) else ""):
            with self.assertRaises(ValueError):
                f.namespace("sfsqa-example", False)

    def test_reject_displaced_fixture_and_shared_target(self):
        import qa_fixture as f
        with mock.patch.object(f, "probe", return_value="already used"), self.assertRaises(ValueError):
            f.namespace("sfsqa-example", False)
        with mock.patch.object(f, "probe", return_value="ssh://remote"), self.assertRaises(ValueError):
            f.docker()


if __name__ == "__main__":
    unittest.main()
