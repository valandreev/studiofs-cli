"""Explicit native pre-release qualification. See docs/lean-qa.md."""

import argparse
from collections import deque
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

import e2e_gate as gate
from qa_fixture import (BACKEND, MANUAL, ROOT, TARGET, backend_identity, diagnostics_dir, digest, fresh,
                        preflight, require, source)

sys.path.insert(0, str(ROOT / "tools/test_successor"))
from run_compat_matrix import forward_tags, workspace_release


def commands(logs, port, prefix, remaining=4):
    cargo = ["cargo", "clippy", "--workspace", "--all-targets", "--locked", "--"]
    tests = ["cargo", "test", "--workspace", "--all-targets", "--locked", "--"]
    mounted = [sys.executable, "-B", "tools/release/e2e_gate.py", "--root", str(logs / "runs"),
               "--run-id-prefix", prefix, "--port-range", f"{port}-{port + 100}"]
    return dict(
        release=["cargo", "build", "--release", "--locked"],
        fmt=["cargo", "fmt", "--all", "--", "--check"],
        docs=cargo + ["-W", "missing-docs"], clippy=cargo + ["-D", "warnings"],
        check=["cargo", "check", "--workspace", "--locked"],
        ordinary=tests + ["--nocapture"], backend=[sys.executable, "-B", "tools/local-backend.py", "up"],
        ignored=tests + ["--ignored", "--nocapture", "--test-threads=1"],
        pairs=mounted + ["--scenarios-only", "--repeat", str(remaining)]
        + (["--cleanup", "--checkpoint"] if remaining > 1 else []),
        final=mounted,
    )


def counts(lines):
    passed = failed = ignored = 0
    for line in lines:
        match = re.search(r"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored", line)
        if match:
            p, f, i = map(int, match.groups())
            passed, failed, ignored = passed + p, failed + f, ignored + i
    require(passed and not failed, "missing or failing libtest results")
    return dict(passed=passed, failed=failed, ignored=ignored)


def gate_counts(data, scope, prefix, repeat, final, partial=False):
    n = data["iterations_run"]
    require(data["run_id_prefix"] == prefix and data["source_commit"] == scope["head"]
            and data["source_dirty"] is False and data["platform"] == scope["platform"]
            and data["repeat"] == repeat, "wrong gate provenance")
    if partial:
        require(0 < n < repeat and not final, "invalid partial gate")
    else:
        require(n == repeat and data["passed"] is True and data["complete"] is True, "incomplete gate")
    steps = gate.STEPS if final else gate.SCENARIO_STEPS
    require(len(data["steps"]) == n * len(steps), "missing gate steps")
    result = []
    for index, row in enumerate(data["steps"]):
        iteration, step = index // len(steps) + 1, steps[index % len(steps)]
        run = gate.run_id_for(prefix, step, iteration, repeat)
        require(row["step"] == step and row["iteration"] == iteration and row["run_id"] == run
                and row["passed"] is True and row["exit_code"] == 0, "failed or unordered step")
        if iteration < repeat:
            require(row["cleaned"] is True or (partial and iteration == n and row["cleaned"] is False),
                    "invalid cleanup evidence")
        if step in gate.SCENARIO_STEPS:
            skipped = row["skipped"]
            require(gate.verified_scenarios(row), "unexpected scenario outcome")
            result.append(dict(run=run, passed=row["scenarios"] - len(skipped), skipped=[s["name"] for s in skipped]))
        else:
            cells = row["matrix"]
            require(row["complete"] is True and cells["total_cells"] == cells["passed"] > 0
                    and cells["failed"] == cells["skipped"] == 0, "incomplete matrix")
            if step == "forward":
                expected = {run + "-" + tag[1:].replace(".", "") + "-" + backend:
                            dict(total_cells=count, passed=count, failed=0, skipped=0)
                            for tag in scope["tags"] for backend, count in (("postgres", 4), ("valkey", 3))}
                require(row["runs"] == expected and cells["passed"] == 7 * len(scope["tags"]), "wrong forward cells")
            result.append(dict(run=run, **cells))
    return result


def seal(state):
    return hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()


def save(logs, state):
    temp = logs / "writing.json"
    with temp.open("x", encoding="utf-8") as stream:
        json.dump(dict(**state, sha256=seal(state)), stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(logs / "summary.json")


def load(logs):
    state = json.loads((logs / "summary.json").read_bytes())
    require(state.pop("sha256") == seal(state), "changed summary")
    return state


def evidence(args, state, row):
    prefix = row["prefix"]
    log = args.logs / (prefix + ".log")
    files = [log]
    stage = row["stage"]
    result = {}
    if stage in ("ordinary", "ignored"):
        with log.open(encoding="utf-8", errors="replace") as lines:
            result = counts(lines)
    if stage in ("pairs", "final"):
        partial = row["status"] != "passed"
        path = args.logs / "runs" / (prefix + ("-progress.json" if partial else "-summary.json"))
        require(not path.is_symlink() and not os.path.lexists(path.with_suffix(".tmp")),
                "inspect unfinished or redirected gate evidence")
        if not partial or path.exists():
            files.append(path)
            result = gate_counts(json.loads(path.read_bytes()), state["scope"], prefix,
                                 row["repeat"], stage == "final", partial)
    return dict(counts=result, hashes={str(p.relative_to(args.logs)): digest(p) for p in files})


def position(args, state):
    stages = list(commands(args.logs, args.port, ""))
    done = pairs = 0
    for i, row in enumerate(state["attempts"]):
        name = stages[done]
        require(row["stage"] == name and row["prefix"] == f"q{args.fixture}-{i}"
                and row["repeat"] == (4 - pairs if name == "pairs" else 1), "invalid receipt order")
        if row["status"] == "passed":
            require(row["exit"] == 0 and row["proof"] == evidence(args, state, row), "invalid receipt")
            done += 1
        else:
            require(row["status"] in ("failed", "interrupted"), "uncertain child state, inspect retained run")
            require(row["log_sha256"] == digest(args.logs / (row["prefix"] + ".log")), "changed failed log")
            if name == "pairs":
                require("proof" in row and row["proof"] == evidence(args, state, row),
                        "unverified pair checkpoint, inspect retained mounts and evidence")
                for step in row["proof"]["counts"]:
                    path = args.logs / "runs" / step["run"]
                    try:
                        path.lstat()
                    except FileNotFoundError:
                        continue
                    raise ValueError(f"cleanup incomplete, inspect retained run {path}")
                if row["status"] == "interrupted":
                    pairs += len(row["proof"]["counts"]) // 2
                else:
                    pairs = 0  # A test failure breaks the sequence of four passing repeats.
    require(bool(state.get("backend")) == (done > stages.index("backend")), "missing backend identity")
    return stages[done:], pairs


def launch(cmd, stage, args, log):
    env = {k: v for k, v in os.environ.items() if not k.startswith("STUDIOFS_") or k in (
        "STUDIOFS_E2E_MOUNT_ROOT", "STUDIOFS_WINFSP_TEST_MOUNT_POINT", "STUDIOFS_WINFSP_FIO_PATH", "STUDIOFS_V033_BIN",
        "STUDIOFS_TEST_TIER_ADDRESS", "STUDIOFS_TEST_TIER_ACCESS", "STUDIOFS_TEST_TIER_SECRET")}
    env.update(TMPDIR=str(args.tmp), TEMP=str(args.tmp), TMP=str(args.tmp), CARGO_TARGET_DIR=str(TARGET),
               CARGO_TERM_COLOR="never", RUSTUP_AUTO_INSTALL="0")
    if stage == "backend":
        fresh(ROOT)
        BACKEND["BACKEND"].mkdir(mode=0o700)
        env["COMPOSE_PROJECT_NAME"] = "sfsqa-" + args.fixture
    if stage == "ignored":
        env.update(BACKEND["env_values"](BACKEND["CERTS"] / "ca.crt"))
        env["STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS"] = "1"
    return subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT, env=env).returncode


def excerpt(log):
    # Never copy arbitrary child output, including values embedded in test names or URLs.
    with log.open(encoding="utf-8", errors="replace") as lines:
        return list(deque((f"line {i}: {m[0]}" for i, line in enumerate(lines, 1)
                           if (m := re.search(r"error\[E\d{4}\]|error:|FAILED|panicked|FAIL|INCOMPLETE|warning:", line))),
                          maxlen=24))


def execute(args, state, stages, pairs):
    for stage in stages:
        scope = state["scope"]
        require(source() == {k: scope[k] for k in ("head", "tree")}, "source changed")
        if stage in ("backend", "ignored", "pairs", "final"):
            require(preflight(args, state.get("backend")) == scope, "fixture or configuration changed")
        prefix = f"q{args.fixture}-{len(state['attempts'])}"
        repeat = 4 - pairs if stage == "pairs" else 1
        cmd = commands(args.logs, args.port, prefix, repeat)[stage]
        row = dict(stage=stage, prefix=prefix, repeat=repeat, status="running", exit=None)
        state["attempts"].append(row)
        save(args.logs, state)
        print(json.dumps(dict(stage=stage, status="running")), flush=True)
        start = time.monotonic()
        path = args.logs / (prefix + ".log")
        with path.open("xb") as log:
            try:
                row["exit"] = launch(cmd, stage, args, log)
            except KeyboardInterrupt:
                row["status"] = "interrupted"
        row["seconds"] = round(time.monotonic() - start, 3)
        try:
            require(source() == {k: scope[k] for k in ("head", "tree")}, "source changed")
            if row["exit"] == 0:
                row["status"] = "passed"
                proof = evidence(args, state, row)
                if stage == "backend":
                    state["backend"] = backend_identity(scope["fixture"])
                row["proof"] = proof
            else:
                if stage == "pairs" and row["exit"] == gate.CLEANUP_INCOMPLETE:
                    row["status"] = "interrupted"
                    row["reason"] = "cleanup incomplete, inspect retained runs"
                elif row["status"] != "interrupted":
                    row["status"] = "failed"
                if stage == "pairs":
                    row["proof"] = evidence(args, state, row)
        except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError):
            row["status"] = "failed"
            row["reason"] = "inspect source, fixture and required evidence"
        if row["status"] != "passed":
            row.update(excerpt=excerpt(path), log_sha256=digest(path))
        save(args.logs, state)
        print(json.dumps(row), flush=True)
        if row["status"] != "passed":
            return 1
    print(json.dumps(dict(status="complete", attempts=len(state["attempts"]), sha256=seal(state))))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("mode", choices=("plan", "preflight", "run", "resume", "status"))
    parser.add_argument("--logs", type=Path)
    parser.add_argument("--fixture")
    parser.add_argument("--tmp", type=Path)
    parser.add_argument("--ipc-sha256")
    parser.add_argument("--port", type=int, default=29000)
    parser.add_argument("--min-gb", type=int, default=200)
    parser.add_argument("--qualified", action="store_true", help=MANUAL)
    args = parser.parse_args(argv)
    if args.mode == "plan":
        print(json.dumps(commands(args.logs or Path("target/qa"), args.port, "example"), indent=2))
        return 0
    require(args.logs and not args.logs.is_symlink(), "choose a new --logs directory under target")
    args.logs = args.logs.resolve()
    require(TARGET.resolve() in args.logs.parents, "logs must be under repository target")
    if args.mode == "status":
        state = load(args.logs)
        print(json.dumps(dict(head=state["scope"]["head"], sha256=seal(state),
                              attempts=[(r["stage"], r["status"], r["exit"]) for r in state["attempts"]])))
        return 0
    require(args.fixture and args.tmp and args.min_gb >= 200, "need --fixture, --tmp and >=200 GB free")
    args.tags = forward_tags(workspace_release(ROOT))
    require(args.tags, "no supported patch gate")
    resume = args.mode == "resume"
    if not resume:
        require(not args.logs.exists(), "choose unused logs")
    state = load(args.logs) if resume else dict(attempts=[])
    scope = preflight(args, state.get("backend"))
    if args.mode == "preflight":
        print(json.dumps(dict(portable="passed", live="unknown", action=MANUAL)))
        return 0
    require(args.qualified, MANUAL)
    if resume:
        require(scope == state["scope"], "changed qualification scope")
    else:
        state["scope"] = scope
        args.logs.mkdir(mode=0o700, parents=True)
        args.tmp.mkdir(mode=0o700)
        stat = args.tmp.stat()
        state["temp_identity"] = [stat.st_dev, stat.st_ino]
    stat = args.tmp.stat()
    require(state["temp_identity"] == [stat.st_dev, stat.st_ino], "temp directory replaced")
    if sys.platform == "linux":
        # Some ordinary tests bind the derived endpoint directly, without starting the host.
        directory = diagnostics_dir(args.tmp)
        if not resume:
            directory.mkdir(mode=0o700)
        require(not directory.is_symlink() and directory.is_dir(), "missing or redirected diagnostics directory")
    lock = args.logs / "active"
    lock.touch(exist_ok=False)
    try:
        if resume:
            require(load(args.logs) == state, "concurrent receipt change")
        stages, pairs = position(args, state)
        args.mode = "resume"
        return execute(args, state, stages, pairs)
    finally:
        lock.unlink()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, IndexError, TypeError, subprocess.SubprocessError) as exc:
        message = str(exc) if type(exc) is ValueError else type(exc).__name__ + ": inspect prerequisites and evidence"
        print(json.dumps(dict(status="blocked", reason=message)))
        sys.exit(2)
