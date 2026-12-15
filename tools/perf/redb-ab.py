#!/usr/bin/env python3
"""Same-machine redb 4.4 (0.2.5 line) vs redb 5.x A/B runner.

Subcommands:

  prepare    Create the baseline worktree at the last redb 4.4 `main` commit
             under target/redb-comparison/, copy the same-source probes into it and
             wire them in. The worktree is disposable; nothing is committed.
  build      Build the release-profile test binaries of studiofs-meta and
             studiofs-cache for both sides and record their SHA-256 values.
  run        Run N alternating trials (A B, then B A, ...) of every probe on
             both sides. Each probe runs as its own process; wall time and
             peak RSS (Unix) or peak working set (Windows) are recorded
             per process.
  summarize  Parse the logs into median [min-max] per metric and side, and
             apply the thresholds declared in
             docs/perf/sfs-1143-redb5-performance.md.

Outputs go under target/redb-comparison/ and are not committed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "target" / "redb-comparison"
BASELINE_COMMIT = "d5c0660f3f7c382ff6dfa7fcd7a74b1f436dd7df"  # parent of the redb upgrade merge
BASELINE_SRC = OUT / "baseline-src"
SIDES = {
    "redb44": {"src": BASELINE_SRC, "target": OUT / "target-redb44"},
    "redb5": {"src": ROOT, "target": OUT / "target-redb5"},
}
PROBE_FILES = [
    "crates/studiofs-meta/src/redb_engine/tests/redb_perf_ab.rs",
    "crates/studiofs-cache/src/payload_index_perf_ab.rs",
]
META_INCLUDE_ANCHOR = 'include!("tests/local_storage_churn.rs");'
META_INCLUDE = 'include!("tests/redb_perf_ab.rs");'
CACHE_INCLUDE_ANCHOR = "    use std::time::Duration;\n"
CACHE_INCLUDE = '    include!("payload_index_perf_ab.rs");\n'

PROBES = [
    # (name, crate, exact test path, extra env, sides)
    ("meta-ops", "studiofs-meta", "redb_engine::tests::redb_metadata_ops_ab_reference", {}, None),
    ("cache-scan", "studiofs-cache", "runtime::cache_index::tests::payload_index_scan_ab_reference", {}, None),
    (
        "churn",
        "studiofs-meta",
        "redb_engine::tests::local_metadata_churn_redb_growth_workload",
        {"STUDIOFS_REDB_CHURN_FILES": "1024", "STUDIOFS_REDB_CHURN_COMPACT": "1"},
        None,
    ),
    (
        "compaction-modes",
        "studiofs-meta",
        "redb_engine::tests::redb5_balanced_vs_maximum_compaction_reference",
        {},
        {"redb5"},
    ),
]


def run(cmd: list[str], cwd: Path, env: dict[str, str] | None = None, **kw) -> subprocess.CompletedProcess:
    print("+", " ".join(cmd), f"(cwd={cwd})", flush=True)
    return subprocess.run(cmd, cwd=cwd, env=env, check=True, **kw)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def redb_version(src: Path) -> str:
    lock = (src / "Cargo.lock").read_text(encoding="utf-8")
    versions = re.findall(r'name = "redb"\nversion = "([^"]+)"', lock)
    return ",".join(versions)


def prepare(_: argparse.Namespace) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    if not BASELINE_SRC.exists():
        run(["git", "worktree", "add", "--detach", str(BASELINE_SRC), BASELINE_COMMIT], ROOT)
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=BASELINE_SRC, check=True, capture_output=True, text=True
    ).stdout.strip()
    if head != BASELINE_COMMIT:
        sys.exit(f"baseline worktree is at {head}, expected {BASELINE_COMMIT}")
    for rel in PROBE_FILES:
        shutil.copyfile(ROOT / rel, BASELINE_SRC / rel)
    tests_rs = BASELINE_SRC / "crates/studiofs-meta/src/redb_engine/tests.rs"
    text = tests_rs.read_text(encoding="utf-8")
    if META_INCLUDE not in text:
        if text.count(META_INCLUDE_ANCHOR) != 1:
            sys.exit("meta include anchor is not unique in the baseline tests.rs")
        text = text.replace(META_INCLUDE_ANCHOR, f"{META_INCLUDE_ANCHOR}\n{META_INCLUDE}", 1)
        tests_rs.write_text(text, encoding="utf-8")
    index_rs = BASELINE_SRC / "crates/studiofs-cache/src/payload_index.rs"
    text = index_rs.read_text(encoding="utf-8")
    if CACHE_INCLUDE not in text:
        if text.count(CACHE_INCLUDE_ANCHOR) != 1:
            sys.exit("cache include anchor is not unique in the baseline payload_index.rs")
        text = text.replace(CACHE_INCLUDE_ANCHOR, f"{CACHE_INCLUDE_ANCHOR}\n{CACHE_INCLUDE}", 1)
        index_rs.write_text(text, encoding="utf-8")
    for side, cfg in SIDES.items():
        print(f"{side}: src={cfg['src']} redb={redb_version(cfg['src'])}")


def test_binary(side: str, crate: str) -> Path:
    cfg = SIDES[side]
    env = dict(os.environ, CARGO_TARGET_DIR=str(cfg["target"]))
    proc = run(
        ["cargo", "test", "--release", "--locked", "-p", crate, "--lib", "--no-run", "--message-format=json"],
        cfg["src"],
        env=env,
        capture_output=True,
        text=True,
    )
    for line in proc.stdout.splitlines():
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        if (
            message.get("reason") == "compiler-artifact"
            and message.get("executable")
            and message.get("target", {}).get("name") == crate.replace("-", "_")
            and message.get("profile", {}).get("test")
        ):
            return Path(message["executable"])
    sys.exit(f"no test binary for {crate} on {side}")


def build(_: argparse.Namespace) -> None:
    identity: dict[str, object] = {
        "host": platform.platform(),
        "machine": platform.machine(),
        "rustc": subprocess.run(["rustc", "-V"], check=True, capture_output=True, text=True).stdout.strip(),
        "sides": {},
    }
    for side, cfg in SIDES.items():
        src_head = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=cfg["src"], check=True, capture_output=True, text=True
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain"], cwd=cfg["src"], check=True, capture_output=True, text=True
        ).stdout.splitlines()
        binaries = {}
        for crate in ("studiofs-meta", "studiofs-cache"):
            binary = test_binary(side, crate)
            binaries[crate] = {"path": str(binary), "sha256": sha256(binary)}
        identity["sides"][side] = {
            "src": str(cfg["src"]),
            "head": src_head,
            "uncommitted_paths": dirty,
            "redb": redb_version(cfg["src"]),
            "binaries": binaries,
        }
    (OUT / "build-identity.json").write_text(json.dumps(identity, indent=2), encoding="utf-8")
    print(json.dumps(identity, indent=2))


def windows_peak_working_set(proc: subprocess.Popen) -> int:
    """Peak working set of an exited child, read from its still-open process handle."""
    import ctypes
    from ctypes import wintypes

    class Counters(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    counters = Counters(cb=ctypes.sizeof(Counters))
    get_info = ctypes.WinDLL("psapi").GetProcessMemoryInfo
    get_info.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
    # Popen keeps the CreateProcess handle open after wait(), so the counters stay readable.
    if not get_info(wintypes.HANDLE(int(proc._handle)), ctypes.byref(counters), counters.cb):
        raise ctypes.WinError()
    return counters.PeakWorkingSetSize


def run_probe(binary: Path, test: str, env: dict[str, str], log: Path) -> dict[str, object]:
    started = time.perf_counter()
    with log.open("w", encoding="utf-8") as out:
        proc = subprocess.Popen(
            [str(binary), "--ignored", "--nocapture", "--exact", test, "--test-threads=1"],
            stdout=out,
            stderr=subprocess.STDOUT,
            env=dict(os.environ, **env),
            cwd=ROOT,
        )
        max_rss = None
        if hasattr(os, "wait4"):
            _, status, usage = os.wait4(proc.pid, 0)
            proc.returncode = os.waitstatus_to_exitcode(status)
            # ru_maxrss is bytes on macOS and KiB on Linux.
            max_rss = usage.ru_maxrss if sys.platform == "darwin" else usage.ru_maxrss * 1024
        else:
            proc.wait()
            if sys.platform == "win32":
                max_rss = windows_peak_working_set(proc)
    wall = time.perf_counter() - started
    text = log.read_text(encoding="utf-8")
    if proc.returncode != 0 or "1 passed" not in text:
        return {"wall_s": wall, "max_rss_bytes": max_rss, "failed": True, "busy_skip": BUSY_SKIP in text}
    return {"wall_s": wall, "max_rss_bytes": max_rss}


# The explicit compaction in a probe can collide with the engine's periodic
# relaxed-durability barrier (`studiofs-redb-durability` holds the write lock
# and a database read guard), which is the designed busy-skip outcome. Only
# that outcome is rerun, at most MAX_BUSY_RERUNS times, and counted.
BUSY_SKIP = "explicit compaction was skipped: SkippedBusy"
MAX_BUSY_RERUNS = 2


def run_probe_counted(binary: Path, test: str, env: dict[str, str], log: Path) -> dict[str, object]:
    busy_reruns = 0
    while True:
        stats = run_probe(binary, test, env, log)
        if not stats.pop("failed", False):
            stats.pop("busy_skip", None)
            return {**stats, "busy_reruns": busy_reruns}
        if not stats["busy_skip"] or busy_reruns >= MAX_BUSY_RERUNS:
            sys.exit(f"probe failed: {log}")
        busy_reruns += 1
        log.replace(log.with_suffix(f".busy{busy_reruns}.txt"))


def archive_previous_run(logs: Path, stats_path: Path) -> None:
    has_logs = logs.exists() and any(logs.iterdir())
    has_stats = stats_path.exists()
    if not has_logs and not has_stats:
        return
    stamp = time.strftime("%Y%m%dT%H%M%S")
    archive = OUT / f"archive-{stamp}"
    suffix = 1
    while archive.exists():
        archive = OUT / f"archive-{stamp}-{suffix}"
        suffix += 1
    archive.mkdir(parents=True)
    # Move process-stats.json before logs so an interruption never leaves stale
    # process statistics active without their matching logs.
    if has_stats:
        stats_path.rename(archive / stats_path.name)
    if has_logs:
        logs.rename(archive / logs.name)


def run_trials(args: argparse.Namespace) -> None:
    if args.trials <= 0:
        sys.exit("--trials must be a positive integer")
    identity = json.loads((OUT / "build-identity.json").read_text(encoding="utf-8"))
    logs = OUT / "logs"
    stats_path = OUT / "process-stats.json"
    # `summarize` reads every log in this directory, so never mix runs: move a
    # previous run's logs and process stats together into a timestamped archive.
    archive_previous_run(logs, stats_path)
    logs.mkdir(parents=True, exist_ok=True)
    process_stats = []
    for trial in range(1, args.trials + 1):
        order = ["redb44", "redb5"] if trial % 2 else ["redb5", "redb44"]
        for side in order:
            binaries = identity["sides"][side]["binaries"]
            for name, crate, test, env, sides in PROBES:
                if sides is not None and side not in sides:
                    continue
                if name == "compaction-modes":
                    env = dict(env, STUDIOFS_REDB_COMPACTION_MAXIMUM_FIRST="1" if trial % 2 == 0 else "0")
                log = logs / f"{side}-{name}-trial{trial}.log"
                stats = run_probe_counted(Path(binaries[crate]["path"]), test, env, log)
                process_stats.append({"trial": trial, "side": side, "probe": name, **stats})
                print(f"trial {trial} {side} {name}: {stats}", flush=True)
    (OUT / "process-stats.json").write_text(json.dumps(process_stats, indent=2), encoding="utf-8")


KV = re.compile(r"(\w+)=([-0-9.]+)\b")
KV_NONE = re.compile(r"(\w+)=none\b")
DEBUG_FIELD = re.compile(r"(physical_file_bytes|fragmented_bytes|last_compaction_duration_ns): Some\((\d+)\)")
DEBUG_FIELD_NONE = re.compile(r"(physical_file_bytes|fragmented_bytes): None\b")


def parse_log(probe: str, text: str) -> dict[str, float | None]:
    metrics: dict[str, float | None] = {}
    for line in text.splitlines():
        # libtest prints `test <name> ... ` without a newline, so the first
        # probe line of a run shares a line with it.
        for marker in ("SFS-1143 ", "SFS-1137 ", "SFS-733 "):
            if marker in line:
                line = line[line.index(marker):]
                break
        if line.startswith("SFS-1143 "):
            tag = re.match(r"SFS-1143 (\w+)=(\S+)", line)
            if not tag:
                continue
            prefix = f"{probe}:{tag.group(1)}={tag.group(2)}"
            rest = line[tag.end():]
            for key, value in KV.findall(rest):
                if key != "samples":
                    metrics[f"{prefix}:{key}"] = float(value)
            for key in KV_NONE.findall(rest):
                if key != "samples":
                    metrics.setdefault(f"{prefix}:{key}", None)
        elif line.startswith("SFS-1137 churn_cycle="):
            cycle = re.search(r"churn_cycle=(\d+)", line).group(1)
            metrics[f"churn:cycle{cycle}:per_file_us"] = float(re.search(r"per_file_us=([0-9.]+)", line).group(1))
        elif line.startswith("SFS-1137 latency="):
            label = re.search(r"latency=(\w+)", line).group(1)
            for key, value in KV.findall(line):
                if key.endswith("_us"):
                    metrics[f"churn:{label}:{key}"] = float(value)
        elif line.startswith("SFS-1137 dirty_reopen_us="):
            for key, value in KV.findall(line):
                metrics[f"churn:{key}"] = float(value)
        elif line.startswith("SFS-733 checkpoint="):
            checkpoint = re.search(r"checkpoint=(\S+)", line).group(1)
            for key, value in DEBUG_FIELD.findall(line):
                metrics[f"churn:{checkpoint}:{key}"] = float(value)
            for key in DEBUG_FIELD_NONE.findall(line):
                metrics.setdefault(f"churn:{checkpoint}:{key}", None)
    return metrics


THRESHOLDS = [
    # (regex on metric name, threshold fraction, gated)
    (r":max_us$", 0.0, False),  # single worst sample: reported, not gated
    (r":p99_us$", 0.25, True),
    (r"(elapsed_us|reopen_us|compaction_duration_ns|total_us|wall_s|restart)", 0.20, True),
    (r":p95_us$", 0.15, True),
    (r"(bytes|_bytes_after)", 0.10, True),
    (r".", 0.10, True),
]
UNGATED = re.compile(r"(reclaimed_bytes|passes|events|scanned|candidates|result|stored_bytes|metadata_bytes|allocated_pages)")


def threshold_for(metric: str) -> tuple[float, bool]:
    if UNGATED.search(metric.split(":")[-1]):
        return 0.0, False
    for pattern, threshold, gated in THRESHOLDS:
        if re.search(pattern, metric):
            return threshold, gated
    return 0.10, True


def summarize(_: argparse.Namespace) -> None:
    logs = OUT / "logs"
    per_side: dict[str, dict[str, list[float]]] = {"redb44": {}, "redb5": {}}
    # Number of trial logs per (side, probe): every metric of that probe must
    # have exactly this many values, or it is reported as incomplete.
    expected: dict[tuple[str, str], int] = {}
    for log in sorted(logs.glob("*.log")):
        side, rest = log.stem.split("-", 1)
        probe = rest.rsplit("-trial", 1)[0]
        expected[(side, probe)] = expected.get((side, probe), 0) + 1
        for metric, value in parse_log(probe, log.read_text(encoding="utf-8")).items():
            bucket = per_side[side].setdefault(metric, [])
            if value is not None:
                bucket.append(value)
    stats_path = OUT / "process-stats.json"
    if stats_path.exists():
        for row in json.loads(stats_path.read_text(encoding="utf-8")):
            for key in ("wall_s", "max_rss_bytes"):
                if row.get(key) is not None:
                    per_side[row["side"]].setdefault(f"{row['probe']}:process:{key}", []).append(float(row[key]))

    probe_sides: dict[str, set[str]] = {
        name: (set(sides) if sides is not None else {"redb44", "redb5"})
        for name, _, _, _, sides in PROBES
    }
    rows = []
    for metric in sorted(set(per_side["redb44"]) | set(per_side["redb5"])):
        a = per_side["redb44"].get(metric, [])
        b = per_side["redb5"].get(metric, [])
        row: dict[str, object] = {"metric": metric, "redb44": a, "redb5": b}
        probe = metric.split(":", 1)[0]
        sides_for_probe = probe_sides.get(probe, {"redb44", "redb5"})
        want = {side: expected.get((side, probe), 0) for side in ("redb44", "redb5")}
        target_n = max((want[side] for side in sides_for_probe), default=0)
        if target_n == 0:
            row["verdict"] = "INCOMPLETE no matching logs"
            rows.append(row)
            continue
        missing = [
            f"{side} {len(values)}/{target_n}"
            for side, values in (("redb44", a), ("redb5", b))
            if side in sides_for_probe and (want[side] != target_n or len(values) != target_n)
        ]
        if missing:
            row["verdict"] = "INCOMPLETE " + ", ".join(missing)
        elif a and b:
            ma, mb = statistics.median(a), statistics.median(b)
            noise = (max(a) - min(a)) / ma if ma else 0.0
            threshold, gated = threshold_for(metric)
            limit = max(threshold, noise)
            verdict = "ok"
            if ma:
                delta = (mb - ma) / ma
                if gated and delta > limit and min(b) > max(a):
                    verdict = "REGRESSION"
                elif gated and delta < -limit and max(b) < min(a):
                    verdict = "improved"
                elif not gated:
                    verdict = "report-only"
                row["delta"] = delta
            else:
                if gated and mb > 0 and min(b) > max(a):
                    verdict = "REGRESSION"
                elif not gated:
                    verdict = "report-only"
                if mb == 0:
                    row["delta"] = 0.0
            row.update(
                median_redb44=ma,
                median_redb5=mb,
                baseline_noise=noise,
                limit=limit,
                verdict=verdict,
            )
        rows.append(row)
    (OUT / "summary.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")

    def fmt(values: list[float]) -> str:
        if not values:
            return "-"
        med = statistics.median(values)
        return f"{med:,.2f} [{min(values):,.2f}-{max(values):,.2f}]"

    lines = ["| metric | redb 4.4.0 median [min-max] | redb 5 median [min-max] | delta | limit | verdict |", "|---|---|---|---|---|---|"]
    for row in rows:
        delta = f"{row['delta']:+.1%}" if "delta" in row else "-"
        limit = f"{row['limit']:.0%}" if "limit" in row else "-"
        lines.append(
            f"| `{row['metric']}` | {fmt(row['redb44'])} | {fmt(row['redb5'])} | {delta} | {limit} | {row.get('verdict', 'one-side')} |"
        )
    (OUT / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    regressions = [row["metric"] for row in rows if row.get("verdict") == "REGRESSION"]
    incomplete = [f"{row['metric']} ({row['verdict']})" for row in rows if str(row.get("verdict", "")).startswith("INCOMPLETE")]
    print(f"incomplete metrics (no verdict): {incomplete or 'none'}")
    print(f"\ncandidate regressions: {regressions or 'none'}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("prepare").set_defaults(func=prepare)
    sub.add_parser("build").set_defaults(func=build)
    run_parser = sub.add_parser("run")
    run_parser.add_argument("--trials", type=int, default=6)
    run_parser.set_defaults(func=run_trials)
    sub.add_parser("summarize").set_defaults(func=summarize)
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
