#!/usr/bin/env python3
"""Pre-release mounted E2E gate: build everything and run every E2E scenario on this host.

Run it once on each release platform (Windows/WinFSP, Linux/FUSE, macOS/macFUSE).
It needs Cargo, Python 3, Docker Compose, the native mount driver and access to
public GitHub releases. Forward upgrades need Python 3.11+.

Steps:
1. Refuses a dirty worktree (release evidence must name a clean commit) unless
   `--allow-dirty`.
2. Builds the release `studiofs`, `studiofs-e2e`, and the verified compiled
   test successor (`tools/test_successor/build.py --require-complete`).
3. `scenarios`: `studiofs-e2e run --scenario release-gate`, every registered
   scenario except opt-in tools and the forward-compat matrix. Scenarios for
   another OS are reported as skipped.
   `valkey`: the Valkey-only release scenarios (`VALKEY_SCENARIOS`) in a run
   with `--meta-backend valkey`.
4. `forward`: for 0.3 patches, upgrade from 0.3.0 and the preceding stable
   patch on PostgreSQL and Valkey, in separate sandboxes.
5. `crash`: the synthetic successor matrix with crash/rollback fault injection.

Each step gets its own run id `<prefix>-<step>`. Every step runs even when an
earlier one fails; the gate writes `<root>/<prefix>-summary.json` and exits 1
when any step failed.

`--repeat N` builds once and runs the selected steps N times in a row, with run
ids `<prefix>-r<i>-<step>`. It stops after the first iteration with a failed step.
`--cleanup` (with `--repeat`) deletes each passed iteration's run directories
before the next iteration starts; the summary keeps their results, and the last
iteration (or the failed one) stays on disk. A run directory that still contains
a mount point is kept and reported instead.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
EXE = ".exe" if sys.platform == "win32" else ""
STEPS = ("scenarios", "valkey", "forward", "crash")
SCENARIO_STEPS = ("scenarios", "valkey")
CLEANUP_INCOMPLETE = 3
# Scenarios the PostgreSQL `release-gate` run would only skip.
VALKEY_SCENARIOS = ("mounted-metadata-access-revocation-valkey",)
MATRIX_ARTIFACT = Path("artifacts/scenarios/mounted-forward-compat-matrix/forward-compat-matrix.json")


def run(cmd: list[str]) -> int:
    print("+ " + " ".join(cmd), flush=True)
    return subprocess.run(cmd, cwd=REPO).returncode


def build() -> None:
    for cmd in (
        # step_command() runs these from REPO/target, so ignore a CARGO_TARGET_DIR override.
        ["cargo", "build", "--release", "-p", "studiofs", "--locked", "--target-dir", str(REPO / "target")],
        ["cargo", "build", "-p", "studiofs-e2e", "--locked", "--target-dir", str(REPO / "target")],
        [sys.executable, "tools/test_successor/build.py", "--require-complete"],
    ):
        if run(cmd) != 0:
            raise SystemExit(f"build failed: {' '.join(cmd)}")


def common_args(args: argparse.Namespace, run_id: str) -> list[str]:
    out = ["--root", args.root, "--run-id", run_id, "--platform", args.platform, "--retain", args.retain]
    if args.port_range:
        out += ["--port-range", args.port_range]
    if args.timeout:
        out += ["--timeout", args.timeout]
    return out


def step_command(step: str, args: argparse.Namespace, run_id: str) -> list[str]:
    if step in ("scenarios", "valkey"):
        selector = ["--scenario", "release-gate"]
        if step == "valkey":
            selector = ["--scenario", ",".join(VALKEY_SCENARIOS), "--meta-backend", "valkey"]
        return [
            str(REPO / "target" / "debug" / f"studiofs-e2e{EXE}"),
            "run",
            *selector,
            "--studiofs-bin",
            str(REPO / "target" / "release" / f"studiofs{EXE}"),
            "--infra",
            "compose",
            *common_args(args, run_id),
        ]
    cmd = [sys.executable, "tools/test_successor/run_compat_matrix.py", "--skip-build"]
    cmd.append("--crash-rollback" if step == "crash" else "--release-forward")
    return cmd + common_args(args, run_id)


def summarize(step: str, run_dir: Path, exit_code: int, *, verify_pair: bool = False) -> dict:
    result = {"step": step, "run_id": run_dir.name, "exit_code": exit_code, "passed": exit_code == 0}
    scenarios = []
    report_path = run_dir / "report.json"
    if report_path.is_file():
        report = json.loads(report_path.read_text(encoding="utf-8"))
        result["report"] = str(report_path)
        result["status"] = report.get("status")
        scenarios = report.get("scenarios", [])
        result["scenarios"] = len(scenarios)
        for status in ("failed", "skipped"):
            result[status] = [
                {"name": s["name"], "error": s.get("error"),
                 **({"kind": s["skip_kind"]} if "skip_kind" in s else {})} for s in scenarios if s.get("status") == status
            ]
    if verify_pair:
        result["passed"] = (result["passed"] and verified_scenarios(result)
                            and all(s.get("status") in ("passed", "skipped") for s in scenarios))
    matrix_path = run_dir / MATRIX_ARTIFACT
    if matrix_path.is_file():
        result["matrix"] = json.loads(matrix_path.read_text(encoding="utf-8")).get("summary")
        # A skipped cell (no published binary for this host) passes but is incomplete evidence.
        result["complete"] = result["matrix"].get("skipped", 0) == 0
    elif step == "forward":
        matrices = {
            path.relative_to(run_dir).parts[0]: json.loads(path.read_bytes())["summary"]
            for path in sorted(run_dir.glob(f"*/{MATRIX_ARTIFACT.as_posix()}"))
        }
        result["complete"] = False
        if matrices:
            result["matrix"] = {
                key: sum(m[key] for m in matrices.values()) for key in ("total_cells", "passed", "failed", "skipped")
            }
            result["runs"] = matrices
            result["complete"] = exit_code == 0 and result["matrix"]["skipped"] == 0
    return result


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=REPO, capture_output=True, text=True, check=True).stdout.strip()


def positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def run_id_for(prefix: str, step: str, iteration: int, repeat: int) -> str:
    return f"{prefix}-{step}" if repeat == 1 else f"{prefix}-r{iteration}-{step}"


def contains_mount_point(run_dir: Path) -> bool:
    # Top-down walk checks each child before descending, so it never walks into a live mount.
    for parent, dirs, _ in os.walk(run_dir):
        if any(os.path.ismount(os.path.join(parent, d)) for d in dirs):
            return True
    return False


def clean_passed_run(result: dict, root: Path) -> None:
    """Record cleanup separately so checkpointed runs can stop on retained directories."""
    run_dir = root / result["run_id"]
    result["cleaned"] = False
    if contains_mount_point(run_dir):
        # A mount that outlived a passing run is a leak to investigate, not something to delete through.
        print(f"--cleanup: keeping {run_dir}: it still contains a mount point", file=sys.stderr, flush=True)
        return
    print(f"--cleanup: removing passed run {run_dir}", flush=True)
    try:
        shutil.rmtree(run_dir)
    except FileNotFoundError:
        pass
    except OSError as err:
        print(f"--cleanup: could not remove {run_dir}: {err}", file=sys.stderr, flush=True)
        return
    result["cleaned"] = True
    result.pop("report", None)  # the path is gone; the summary keeps the parsed results


def verified_scenarios(row: dict) -> bool:
    return (row.get("status") == "passed" and not row["failed"]
            and row["scenarios"] > len(row["skipped"])
            and all(s.get("kind") == "unsupported_platform" for s in row["skipped"]))


def checkpoint(path: Path, progress: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    with temp.open("x", encoding="utf-8") as stream:
        json.dump(progress, stream)
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)
    if os.name == "posix":
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    parser.add_argument("--run-id-prefix", default=f"release-gate-{stamp}")
    parser.add_argument("--root", default="target/e2e-runs")
    parser.add_argument("--platform", default="auto")
    parser.add_argument("--retain", default="on-failure", choices=("always", "on-failure", "never"))
    parser.add_argument("--port-range", default=None)
    parser.add_argument("--timeout", default=None, help="per-scenario timeout passed to studiofs-e2e (its default is 5m), e.g. 30m")
    parser.add_argument("--step", action="append", choices=STEPS, help="run only these steps (repeatable)")
    parser.add_argument("--skip-build", action="store_true", help="reuse binaries from an earlier gate build")
    parser.add_argument("--allow-dirty", action="store_true", help="allow uncommitted changes (not release evidence)")
    parser.add_argument(
        "--scenarios-only",
        action="store_true",
        help="run only the scenarios and valkey steps on any worktree, omitting forward and crash",
    )
    parser.add_argument(
        "--repeat",
        type=positive_int,
        default=1,
        help="run the selected steps N times in a row; stop after the first failed iteration",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="with --repeat, delete a passed iteration's run directories before the next one (the last is kept)",
    )
    parser.add_argument("--checkpoint", action="store_true", help="record completed pairs before the next iteration")
    args = parser.parse_args()
    if args.checkpoint and (not args.scenarios_only or not args.cleanup):
        parser.error("--checkpoint requires --scenarios-only --cleanup")
    if args.scenarios_only and args.step:
        parser.error("--scenarios-only selects its own steps; drop --step or --scenarios-only")
    if args.cleanup and args.repeat == 1:
        parser.error("--cleanup only removes iterations before the next one; pass --repeat N with N > 1")
    if args.scenarios_only:
        args.allow_dirty = True

    missing = [tool for tool in ("cargo", "docker") if shutil.which(tool) is None]
    if missing:
        print(f"missing required tools on PATH: {', '.join(missing)}", file=sys.stderr)
        return 2
    # The CLI can exist while its engine is down (macOS OrbStack not started, Docker Desktop stopped).
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        print("docker engine is not reachable; start OrbStack (macOS) or Docker Desktop, then retry", file=sys.stderr)
        return 2
    commit = git("rev-parse", "HEAD")
    dirty = git("status", "--porcelain", "--untracked-files=no")
    if dirty and not args.allow_dirty:
        print("worktree has uncommitted changes; commit them or pass --allow-dirty:\n" + dirty, file=sys.stderr)
        return 2

    if not args.skip_build:
        build()
    elif not args.allow_dirty:
        manifest = REPO / "target" / "test-successor" / "manifest.json"
        built = json.loads(manifest.read_text(encoding="utf-8")).get("source_commit") if manifest.is_file() else None
        if built != commit:
            print(f"--skip-build: binaries were built from {built}, not HEAD {commit}; rebuild", file=sys.stderr)
            return 2

    steps = args.step or (SCENARIO_STEPS if args.scenarios_only else STEPS)
    results = []
    for iteration in range(1, args.repeat + 1):
        for step in steps:
            run_id = run_id_for(args.run_id_prefix, step, iteration, args.repeat)
            print(f"=== iteration {iteration}/{args.repeat} step {step} (run id {run_id}) ===", flush=True)
            exit_code = run(step_command(step, args, run_id))
            result = summarize(step, REPO / args.root / run_id, exit_code, verify_pair=args.checkpoint)
            results.append({"iteration": iteration, **result})
        if not all(r["passed"] for r in results):
            if iteration < args.repeat:
                print(f"iteration {iteration} failed; skipping the remaining {args.repeat - iteration}", flush=True)
            break
        if args.cleanup and iteration < args.repeat:
            current = results[-len(steps):]
            if args.checkpoint:
                # Capture results once. Resume checks the pending directories independently.
                for row in current:
                    row["cleaned"] = False
                path = REPO / args.root / f"{args.run_id_prefix}-progress.json"
                checkpoint(path, dict(run_id_prefix=args.run_id_prefix, source_commit=commit,
                                      source_dirty=bool(dirty), platform=sys.platform, repeat=args.repeat,
                                      iterations_run=iteration, steps=results))
            for row in current:
                clean_passed_run(row, REPO / args.root)
            if args.checkpoint and not all(row["cleaned"] for row in current):
                print("cleanup incomplete, inspect retained runs before resuming", file=sys.stderr)
                return CLEANUP_INCOMPLETE

    summary = {
        "run_id_prefix": args.run_id_prefix,
        "source_commit": commit,
        "source_dirty": bool(dirty),
        "platform": sys.platform,
        "repeat": args.repeat,
        "iterations_run": results[-1]["iteration"],
        "passed": all(r["passed"] for r in results),
        "complete": all(r.get("complete", True) for r in results),
        "steps": results,
    }
    summary_path = REPO / args.root / f"{args.run_id_prefix}-summary.json"
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    print("=== release gate summary ===")
    for r in results:
        line = f"#{r['iteration']} {r['step']:<10} {'PASS' if r['passed'] else 'FAIL'}  run_id={r['run_id']}"
        if "scenarios" in r:
            line += f"  scenarios={r['scenarios']} failed={len(r['failed'])} skipped={len(r['skipped'])}"
        if r.get("matrix"):
            line += f"  cells={r['matrix']}"
            if not r["complete"]:
                line += "  INCOMPLETE"
        print(line)
        for failed in r.get("failed", []):
            print(f"    failed: {failed['name']}: {failed['error']}")
    print(f"summary: {summary_path}")
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
