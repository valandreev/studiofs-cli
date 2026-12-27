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


if __name__ == "__main__":
    unittest.main()
