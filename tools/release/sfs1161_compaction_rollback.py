"""SFS-1161: verify 0.2.5 rollback after a real 0.2.6 local redb compaction.

Usage (repository root, `.env` or environment variables present):

    python3 tools/release/sfs1161_compaction_rollback.py <run-id> [--candidate target/release/studiofs] [--mode startup|idle]

Default `--mode startup` exercises the unmodified 0.2.6 production compaction path
(`run_startup_local_metadata_compaction` -> `RedbMetaEngine::compact_local_storage` ->
`redb::Database::compact(CompactionMode::Balanced)`) on a heavily churned (> 20 MiB,
> 90% fragmented) dirty metadata redb with pending uploads / unpublished events:

  1. 0.2.6 `init` and `mount` (`--upload-limit 2`): writes survivor files, runs an
     interleaved metadata churn workload (1,000 files with 2 KiB xattrs, keeping
     1 in 5 alive so live B-tree leaves pin regions) until `.studiofs-runtime-stats`
     confirms the settled metadata redb exceeds the production compaction thresholds
     (>= 4 MiB file, >= 1 MiB and >= 25% fragmented), writes a 24 MiB random pending
     file, and stops cleanly with pending uploads / unpublished events > 0.
  2. 0.2.6 remounts (`--upload-limit 2`, no write probe): `run_startup_local_metadata_compaction`
     runs `compact_local_storage()` (`CompactionMode::Balanced`) on the > 20 MiB
     fragmented dirty redb. Reads `.studiofs-runtime-stats` once to verify
     `last_result_compacted == 1`, `bytes_before >= 4 MiB`, and `bytes_after < bytes_before`,
     then stops cleanly with ZERO user writes after compaction.
  3. Runs read-only stopped-cache probes (`0.2.6 compatibility / upgrade --dry-run / status --verbose`
     and `0.2.5 compatibility / upgrade --dry-run`), keeping the compacted redb
     byte-identical right up to 0.2.5 `mount` while verifying pending work > 0.
  4. Rollback: mounts the exact compacted dirty cache with published v0.2.5
     (unthrottled), verifies every surviving file by SHA-256 (including the handed-over
     24 MiB file and sampled churn survivors) and deleted churn files as absent,
     writes, overwrites and deletes files, and drains to a fresh 0.2.6 client that
     must read every file by SHA-256.
  5. Stops cleanly, confirms device+inode retention (no silent cache reset), zero
     residual handles (`lsof`), and that unpublished events and pending uploads drain to 0.

`--mode idle` instead waits hands-off on mount #1 for `background_local_metadata_compaction`
(15-minute idle window; on macOS, periodic OS `statfs()` calls increment `activity_generation`
and prevent the 15-minute foreground-idle window from elapsing on a desktop macFUSE mount).

Note: 0.2.6 compacts only the local metadata redb (`<vol>.db`) in production;
`index/cache.redb` has no production compaction path (`db.compact` appears only
under `#[cfg(test)]` in `crates/studiofs-cache/src/payload_index.rs`).

Artifacts: `target/sfs-1161/<run-id>/` (`results.json`, `driver.log`, per-step logs).
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import hashlib
import json
import os
import re
import shutil
import sys
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sfs1144_windows_cache_upgrade as base  # noqa: E402

ROOT = base.ROOT
EXE = base.EXE
POSIX = base.POSIX
MACOS = base.MACOS
LINUX = base.LINUX

COMPACTION_MIN_FILE_BYTES = 4 * 1024 * 1024
COMPACTION_MIN_FRAGMENTED_BYTES = 1024 * 1024
COMPACTION_MIN_FRAGMENTATION_DENOM = 4

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
RUNTIME_STATS_FILE = ".studiofs-runtime-stats"
CHURN_PREFIX = "churn/"
CHURN_SURVIVOR_DATA = b"sfs1161-churn-survivor\n"
DRAIN_KEYS = ("unpublished.new", "unpublished.old", "pending_uploads.new", "pending_uploads.old")


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def parse_runtime_stats(text: str) -> dict[str, int]:
    """Parse `.studiofs-runtime-stats` gauge and counter lines into `{name: int}`."""
    metrics: dict[str, int] = {}
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) < 4 or parts[0] not in ("gauge", "counter"):
            continue
        try:
            metrics[parts[1]] = int(parts[3])
        except ValueError:
            continue
    return metrics


def compaction_worthwhile(
    stats: dict[str, int],
    min_file_bytes: int = COMPACTION_MIN_FILE_BYTES,
    min_fragmented_bytes: int = COMPACTION_MIN_FRAGMENTED_BYTES,
) -> bool:
    """Mirror `local_redb_compaction_worthwhile` in `crates/studiofs-vfs/src/vfs/workers.rs`."""
    file_bytes = stats.get("metadata.metadata_redb_physical_file_bytes")
    frag_bytes = stats.get("metadata.metadata_redb_fragmented_bytes")
    if file_bytes is None or frag_bytes is None:
        return False
    return (
        file_bytes >= min_file_bytes
        and frag_bytes >= min_fragmented_bytes
        and frag_bytes * COMPACTION_MIN_FRAGMENTATION_DENOM >= file_bytes
    )


def _extract_opt_int(line: str, field: str) -> int | None:
    m = re.search(rf"\b{field}=Some\((\d+)\)", line)
    if m:
        return int(m.group(1))
    m = re.search(rf"\b{field}=(\d+)\b", line)
    return int(m.group(1)) if m else None


def parse_compaction_attempts(log_text: str) -> list[dict[str, object]]:
    """Parse `local metadata redb compaction attempt` tracing lines."""
    attempts: list[dict[str, object]] = []
    for raw_line in strip_ansi(log_text).splitlines():
        if "local metadata redb compaction attempt" not in raw_line:
            continue
        res = re.search(r'\bresult="?([a-z_]+)"?', raw_line)
        trig = re.search(r'\btrigger_reason="?([a-z_]+)"?', raw_line)
        fg = re.search(r"\bforeground_metadata_work_arrived=(true|false)\b", raw_line)
        attempts.append({
            "line": raw_line.strip(),
            "result": res.group(1) if res else None,
            "trigger_reason": trig.group(1) if trig else None,
            "idle_ms": _extract_opt_int(raw_line, "idle_ms"),
            "elapsed_ms": _extract_opt_int(raw_line, "elapsed_ms"),
            "bytes_before": _extract_opt_int(raw_line, "bytes_before"),
            "bytes_after": _extract_opt_int(raw_line, "bytes_after"),
            "foreground_metadata_work_arrived": (fg.group(1) == "true") if fg else None,
        })
    return attempts


def parse_startup_compactions(log_text: str) -> list[dict[str, object]]:
    """Parse `startup compacted local metadata storage` tracing lines."""
    events: list[dict[str, object]] = []
    for raw_line in strip_ansi(log_text).splitlines():
        if (
            "startup compacted local metadata storage" in raw_line
            or "startup local metadata compaction took longer than expected" in raw_line
        ):
            events.append({
                "line": raw_line.strip(),
                "elapsed_ms": _extract_opt_int(raw_line, "elapsed_ms"),
            })
    return events


def sha_file(path: Path, chunk_size: int = 1024 * 1024) -> tuple[int, str]:
    """Stream-hash a file without loading large payloads fully into RAM."""
    h = hashlib.sha256()
    total = 0
    with open(path, "rb") as f:
        while True:
            buf = f.read(chunk_size)
            if not buf:
                break
            total += len(buf)
            h.update(buf)
    return total, h.hexdigest()


def write_random_file(path: Path, total_bytes: int, chunk_size: int = 4 * 1024 * 1024) -> tuple[int, str]:
    """Write `total_bytes` of incompressible random data, returning `(size, sha256)`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    h = hashlib.sha256()
    remaining = total_bytes
    with open(path, "wb") as f:
        while remaining > 0:
            n = min(chunk_size, remaining)
            chunk = os.urandom(n)
            f.write(chunk)
            h.update(chunk)
            remaining -= n
        f.flush()
    return total_bytes, h.hexdigest()


def write_bytes_hashed(path: Path, data: bytes) -> tuple[int, str]:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return len(data), base.sha(data)


def _macos_libc():
    libc = ctypes.CDLL("libc.dylib", use_errno=True)
    libc.setxattr.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_uint32,
        ctypes.c_int,
    ]
    libc.setxattr.restype = ctypes.c_int
    return libc


_LIBC = _macos_libc() if MACOS else None


def set_user_xattr(path: Path, name: str, value: bytes) -> bool:
    """Attach a user extended attribute on macOS or Linux; returns False if unsupported."""
    if LINUX and hasattr(os, "setxattr"):
        os.setxattr(path, name, value)
        return True
    if MACOS and _LIBC is not None:
        rc = _LIBC.setxattr(
            os.fsencode(path),
            name.encode("utf-8"),
            value,
            len(value),
            0,
            0,
        )
        if rc != 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err), str(path))
        return True
    return False


class Run(base.Run):
    def __init__(self, run_id: str, bins: dict[str, Path]):
        self.bins = bins
        self.out = ROOT / "target/sfs-1161" / run_id
        self.out.mkdir(parents=True, exist_ok=True)
        self.log = open(self.out / "driver.log", "a", encoding="utf-8")
        self.results = []
        env = base.load_env()
        self.env = env
        self.schema = f"sfs1161_{base.run_id_arg(run_id).replace('-', '_')}"
        self.base_dsn = env["STUDIOFS_TEST_PG_DSN"]
        self.dsn = base.schema_dsn(self.base_dsn, self.schema)
        secrets = {k: env[k] for k in base.CREDENTIAL_KEYS if env.get(k)}
        short = [k for k, v in secrets.items() if len(v) < base.MIN_SECRET_LEN]
        if short:
            raise SystemExit(
                f"{', '.join(short)} is shorter than {base.MIN_SECRET_LEN} characters and cannot be "
                "redacted safely from logs; use longer credentials (environment variables override .env)"
            )
        self.secret_re = base.secret_pattern([*secrets.values(), self.dsn])


def read_runtime_stats(c: base.Client, save_name: str) -> dict[str, int]:
    text = c.path(RUNTIME_STATS_FILE).read_text(encoding="utf-8")
    (c.dir / save_name).write_text(text, encoding="utf-8")
    return parse_runtime_stats(text)


def summarize_redb_stats(stats: dict[str, int]) -> dict[str, int | None]:
    keys = [
        "metadata.metadata_redb_physical_file_bytes",
        "metadata.metadata_redb_allocated_pages",
        "metadata.metadata_redb_stored_bytes",
        "metadata.metadata_redb_metadata_bytes",
        "metadata.metadata_redb_fragmented_bytes",
        "metadata.metadata_redb_retained_local_event_span",
        "metadata.metadata_redb_local_event_log_pruned_rows_total",
        "metadata.metadata_redb_compaction_attempts_total",
        "metadata.metadata_redb_compaction_compacted_total",
        "metadata.metadata_redb_compaction_no_work_total",
        "metadata.metadata_redb_compaction_skipped_busy_total",
        "metadata.metadata_redb_compaction_errors_total",
        "metadata.metadata_redb_compaction_last_result_compacted",
        "metadata.metadata_redb_compaction_last_success_bytes_before",
        "metadata.metadata_redb_compaction_last_success_bytes_after",
    ]
    return {k.removeprefix("metadata."): stats.get(k) for k in keys}


def redb_sizes(c: base.Client, vol: str) -> dict[str, int]:
    return {str(p.relative_to(c.dir)): os.stat(p).st_size for p in c.redb_files(vol)}


def verify_expected(c: base.Client, ver: str, expected: dict[str, tuple[int, str]], absent: list[str]) -> None:
    """Read every expected file by SHA-256 and confirm every deleted path is absent.

    Churn files (hundreds) are aggregated into one read check and one absence check
    listing the mismatches, so `results.json` stays readable.
    """
    for rel, (exp_size, exp_sha) in expected.items():
        if rel.startswith(CHURN_PREFIX):
            continue
        size, digest = sha_file(c.path(rel))
        c.run.check(
            f"{c.label} {ver} read {rel}",
            size == exp_size and digest == exp_sha,
            f"{size} bytes sha256={digest[:12]}",
        )
    for rel in absent:
        if not rel.startswith(CHURN_PREFIX):
            c.run.check(f"{c.label} {ver} absent {rel}", not c.path(rel).exists())
    churn_read = {rel: exp for rel, exp in expected.items() if rel.startswith(CHURN_PREFIX)}
    if churn_read:
        bad = [rel for rel, exp in churn_read.items() if not c.path(rel).exists() or sha_file(c.path(rel)) != exp]
        c.run.check(
            f"{c.label} {ver} read all {len(churn_read)} churn survivors",
            not bad,
            f"mismatched={len(bad)} first={bad[:3]}",
        )
    churn_absent = [rel for rel in absent if rel.startswith(CHURN_PREFIX)]
    if churn_absent:
        present = [rel for rel in churn_absent if c.path(rel).exists()]
        c.run.check(
            f"{c.label} {ver} all {len(churn_absent)} deleted churn files absent",
            not present,
            f"present={len(present)} first={present[:3]}",
        )


def run_churn_until_worthwhile(
    c: base.Client,
    vol: str,
    files_per_batch: int,
    max_batches: int,
    target_file_bytes: int,
    target_frag_bytes: int,
    keep_every: int = 5,
) -> tuple[dict[str, int], list[str], list[str]]:
    """Create metadata-heavy files and unlink most of them (keeping 1 in `keep_every`).

    Keeping interleaved survivors pins live B-tree leaves across regions so redb
    cannot trivially auto-shrink trailing empty regions after event-log pruning,
    leaving real internal fragmentation for `background_local_metadata_compaction`.
    """
    deleted_paths: list[str] = []
    kept_paths: list[str] = []
    xattr_payload = (b"sfs1161-compaction-churn-xattr-" * 70)[:2048]
    xattr_supported = True
    stats: dict[str, int] = {}

    for batch in range(1, max_batches + 1):
        batch_dir = c.path(f"churn/b{batch:02d}")
        batch_dir.mkdir(parents=True, exist_ok=True)
        created: list[Path] = []
        for idx in range(files_per_batch):
            sub = batch_dir / f"d{idx % 10:02d}"
            if idx < 10:
                sub.mkdir(exist_ok=True)
            src = sub / f"tmp-{batch:02d}-{idx:05d}-{'a' * 96}.dat"
            dst = sub / f"ren-{batch:02d}-{idx:05d}-{'b' * 96}.dat"
            src.write_bytes(b"")
            if xattr_supported:
                try:
                    xattr_supported = set_user_xattr(src, "user.sfs1161", xattr_payload)
                except OSError as exc:
                    # Only a missing xattr feature downgrades the churn; EIO/ENOTCONN/ENOSPC fail the run.
                    if exc.errno not in (errno.ENOTSUP, errno.EOPNOTSUPP):
                        raise
                    xattr_supported = False
            src.rename(dst)
            created.append(dst)

        # Keep 1 in `keep_every` files pinned across regions; delete the rest.
        kept_in_batch: list[Path] = []
        deleted_in_batch: list[Path] = []
        for idx, p in enumerate(created):
            if keep_every > 0 and idx % keep_every == 0:
                kept_in_batch.append(p)
            else:
                p.unlink()
                deleted_in_batch.append(p)

        # Write non-empty content to every kept file so it publishes as a normal tracked file
        # (0-byte freshly created regular files remain local unpublished empty drafts) and the
        # rollback can read every survivor by SHA-256.
        for kept_path in kept_in_batch:
            kept_path.write_bytes(CHURN_SURVIVOR_DATA)
            kept_paths.append(str(kept_path.relative_to(c.path(""))))
        deleted_paths.extend(str(p.relative_to(c.path(""))) for p in deleted_in_batch)

        # Wait until local event-log pruning settles (span == 0), then wait past the 5s
        # page-stats cache TTL so physical_file_bytes and fragmented_bytes are both fresh.
        settle_deadline = time.monotonic() + 30.0
        pruned_at: float | None = None
        while time.monotonic() < settle_deadline:
            time.sleep(2.0)
            stats = read_runtime_stats(c, f"runtime-stats-churn-b{batch:02d}.txt")
            span = stats.get("metadata.metadata_redb_retained_local_event_span")
            if span == 0:
                if pruned_at is None:
                    pruned_at = time.monotonic()
                elif time.monotonic() - pruned_at >= 6.0:
                    break

        if pruned_at is None:
            c.run.say(f"churn batch {batch}: local event-log pruning did not settle within 30 s; using last stats")
        phys = stats.get("metadata.metadata_redb_physical_file_bytes")
        frag = stats.get("metadata.metadata_redb_fragmented_bytes")
        span = stats.get("metadata.metadata_redb_retained_local_event_span")
        ratio = (frag / phys * 100.0) if (phys and frag) else 0.0
        c.run.say(
            f"churn batch {batch}: files={files_per_batch} kept={len(kept_in_batch)} xattr={xattr_supported} "
            f"settled physical={phys} fragmented={frag} ({ratio:.1f}%) retained_event_span={span} "
            f"disk={redb_sizes(c, vol)}"
        )
        if compaction_worthwhile(stats, target_file_bytes, target_frag_bytes):
            return stats, deleted_paths, kept_paths

    return stats, deleted_paths, kept_paths


def stopped_probes_readonly_first(c: base.Client, ver: str, vol: str, run_old_status: bool) -> dict[str, object]:
    """Run stopped-cache probes.

    When `run_old_status` is False (right before 0.2.5 mounts the freshly compacted cache),
    skip 0.2.5 `status` (which rewrites stopped redb files in 0.2.5) so 0.2.5 `mount`
    opens the byte-identical post-compaction redb produced by 0.2.6.
    """
    reports: dict[str, object] = {}
    probe_plan = [
        ("new", "compatibility"),
        ("new", c.migration_command("new")),
        ("new", "status"),
        ("old", "compatibility"),
        ("old", c.migration_command("old")),
    ]
    if run_old_status:
        probe_plan.append(("old", "status"))

    for v, cmd in probe_plan:
        args = [cmd, vol]
        if cmd == "status":
            args += ["--cache-dir", str(c.cache), "--verbose"]
        elif cmd in ("upgrade", "mupdate"):
            args += ["--dry-run", "--cache-dir", str(c.cache)]
        before = {str(p): sha_file(p) for p in c.redb_files(vol)}
        code, out = c.cli(v, args, f"stopped{c.step}-{cmd}", expect_ok=False)
        after = {str(p): sha_file(p) for p in c.redb_files(vol)}
        reports[f"{cmd}.{v}.exit"] = code
        fatal = v == "new" or cmd != "status"
        c.run.check(
            f"{c.label} {v} {cmd} after {ver} step {c.step} leaves redb files unchanged",
            before == after,
            fatal=fatal,
        )
        c.run.check(
            f"{c.label} {v} {cmd} after {ver} step {c.step} exits 0",
            code == 0,
            out.strip().splitlines()[-1] if code and out.strip() else "",
            fatal=fatal,
        )
        if cmd == "status":
            m = re.search(r"Pending uploads:\s+(\d+)", out)
            reports[f"pending_uploads.{v}"] = int(m.group(1)) if m else None
        elif cmd == "compatibility":
            m = re.search(r"Unpublished events: (\d+)", out)
            reports[f"unpublished.{v}"] = int(m.group(1)) if m else None
            c.run.check(
                f"{c.label} {v} compatible_rw, layout 6 after {ver} step {c.step}",
                "Overall: compatible_rw" in out and "Layout:             6" in out,
                out.strip()[-200:] if code != 0 else "",
            )

    c.run.check(
        f"{c.label} both binaries agree on unpublished events after {ver} step {c.step}",
        reports.get("unpublished.new") is not None
        and reports.get("unpublished.old") == reports.get("unpublished.new"),
        str(reports),
    )
    c.run.say(f"{c.label}: stopped reports after {ver}: {reports}")
    return reports


def drained(reports: dict[str, object]) -> bool:
    return all(reports.get(k) == 0 for k in DRAIN_KEYS)


def converge_fresh_client(
    run: Run, fresh: base.Client, vol: str, expected: dict[str, tuple[int, str]], absent: list[str]
) -> None:
    """Discover the volume on a fresh 0.2.6 client and poll (bounded) until it sees every change."""
    fresh.cli("new", ["discover", vol, "--meta", run.dsn], "discover")
    fresh.mount("new", vol)
    deadline = time.monotonic() + 900.0
    while time.monotonic() < deadline:
        try:
            if all(sha_file(fresh.path(rel)) == exp for rel, exp in expected.items()) and not any(
                fresh.path(rel).exists() for rel in absent
            ):
                break
        except OSError:
            pass
        time.sleep(1.0)
    verify_expected(fresh, "new", expected, absent)
    fresh.umount("new")


def drain_after_rollback(run: Run, c: base.Client, vol: str, evidence: dict[str, object]) -> None:
    """Probe the stopped cache; give 0.2.5 up to three write-free mounts to drain, then require 0/0."""
    reports = stopped_probes_readonly_first(c, "old", vol, run_old_status=True)
    for _ in range(3):
        if drained(reports):
            break
        run.say(f"client: work still pending after clean stop {reports}; brief 0.2.5 drain mount")
        c.mount("old", vol, write_probe=False)
        c.umount("old")
        reports = stopped_probes_readonly_first(c, "old", vol, run_old_status=True)
    evidence["stopped_after_rollback"] = reports
    evidence["post_rollback_disk_bytes"] = redb_sizes(c, vol)
    run.check("pending work drained to 0 after 0.2.5 rollback", drained(reports), str(reports))


def sequence(run: Run, args: argparse.Namespace, evidence: dict[str, object]) -> None:
    vol = f"sfs1161-{run.out.name}"
    c = base.Client(run, "client", base.mount_point(run, "P:", vol))
    fresh = base.Client(run, "fresh", base.mount_point(run, "R:", vol))
    expected: dict[str, tuple[int, str]] = {}
    absent: list[str] = []
    evidence.update({
        "volume": vol,
        "schema": run.schema,
        "mode": args.mode,
        "payload_index_compacted": False,
        "payload_index_note": (
            "0.2.6 has no production compaction path for index/cache.redb "
            "(db.compact appears only under #[cfg(test)] in crates/studiofs-cache/src/payload_index.rs)."
        ),
    })
    env = run.env
    try:
        # 1. Initialize volume with 0.2.6.
        c.cli(
            "new",
            [
                "init",
                vol,
                "--endpoint",
                env["STUDIOFS_S3_ENDPOINT"],
                "--bucket",
                env["STUDIOFS_S3_BUCKET"],
                "--access-key",
                env["STUDIOFS_S3_ACCESS_KEY"],
                "--secret-key",
                env["STUDIOFS_S3_SECRET_KEY"],
                "--meta",
                run.dsn,
            ],
            "init",
        )
        run.say(f"0.2.6 initialized {vol}")

        # 2. Mount 0.2.6 and build a heavily churned (> 4 MiB, > 25% fragmented) metadata redb.
        mount1_extra = ["--log-level", "info,studiofs_vfs::vfs::workers=debug"]
        if args.mode == "startup":
            mount1_extra = ["--upload-limit", str(args.upload_limit), *mount1_extra]
        c.mount("new", vol, mount1_extra)

        expected["s1-new/small.txt"] = write_bytes_hashed(c.path("s1-new/small.txt"), b"written by 0.2.6 before compaction\n")
        expected["s1-new/random-3m.bin"] = write_random_file(c.path("s1-new/random-3m.bin"), 3 * 1024 * 1024)
        expected["shared/overwrite.txt"] = write_bytes_hashed(
            c.path("shared/overwrite.txt"),
            b"overwritten by 0.2.6 before compaction\n" * 100,
        )
        verify_expected(c, "new", expected, absent)

        target_file_bytes = max(COMPACTION_MIN_FILE_BYTES, args.target_file_mib * 1024 * 1024)
        target_frag_bytes = max(COMPACTION_MIN_FRAGMENTED_BYTES, args.target_frag_mib * 1024 * 1024)
        churn_stats, deleted_paths, kept_paths = run_churn_until_worthwhile(
            c,
            vol,
            files_per_batch=args.churn_batch_files,
            max_batches=args.churn_max_batches,
            target_file_bytes=target_file_bytes,
            target_frag_bytes=target_frag_bytes,
        )
        absent.extend(deleted_paths)
        survivor_expected = (len(CHURN_SURVIVOR_DATA), base.sha(CHURN_SURVIVOR_DATA))
        for rel in kept_paths:
            expected[rel] = survivor_expected
        evidence["churn_survivors"] = len(kept_paths)
        evidence["churn_deleted"] = len(deleted_paths)
        run.check(
            "0.2.6 metadata redb exceeds compaction thresholds after churn",
            compaction_worthwhile(churn_stats),
            str(summarize_redb_stats(churn_stats)),
        )

        if args.mode == "startup":
            # Write a throttled incompressible pending file right before stopping mount #1 so the
            # database compacted on mount #2 startup is both heavily fragmented (> 20 MiB) AND dirty.
            pending_rel = f"s1-new/pending-{args.pending_mib}m.bin"
            expected[pending_rel] = write_random_file(c.path(pending_rel), args.pending_mib * 1024 * 1024)
            run.say(f"0.2.6 wrote {pending_rel} ({args.pending_mib} MiB random, upload-limit={args.upload_limit} Mbps)")
            pre_compaction_stats = read_runtime_stats(c, "runtime-stats-pre-compaction.txt")
            evidence["pre_compaction_stats"] = summarize_redb_stats(pre_compaction_stats)
            evidence["pre_compaction_disk_bytes"] = redb_sizes(c, vol)
            c.umount("new")

            ids = c.identities(vol)
            evidence["identities_before_compaction"] = {k: list(v) for k, v in ids.items()}
            evidence["stopped_before_compaction_disk_bytes"] = redb_sizes(c, vol)
            run.check("0.2.6 cache has metadata redb and payload index", len(ids) >= 2, str(ids))
            r_before_compaction = stopped_probes_readonly_first(c, "new", vol, run_old_status=False)
            evidence["stopped_before_compaction"] = r_before_compaction
            run.check(
                "0.2.6 pre-compaction stop has unpublished work to carry through compaction",
                (r_before_compaction.get("unpublished.new") or 0) > 0
                or (r_before_compaction.get("pending_uploads.new") or 0) > 0,
                str(r_before_compaction),
            )

            # 3. Remount 0.2.6 (`write_probe=False`, zero user writes): run_startup_local_metadata_compaction
            #    calls production RedbMetaEngine::compact_local_storage() (CompactionMode::Balanced).
            c.mount("new", vol, ["--upload-limit", str(args.upload_limit)], write_probe=False)
            mount2_log = c.dir / f"mount{c.step}.new.log"
            mount2_text = mount2_log.read_text(encoding="utf-8", errors="replace")
            startup_events = parse_startup_compactions(mount2_text)
            evidence["startup_compactions_mount2"] = startup_events
            run.check(
                "0.2.6 startup compaction logged on the fragmented dirty metadata redb",
                len(startup_events) >= 1,
                str(startup_events),
            )

            post_compaction_stats = read_runtime_stats(c, "runtime-stats-post-compaction.txt")
            post_compaction_disk = redb_sizes(c, vol)
            evidence["post_compaction_stats"] = summarize_redb_stats(post_compaction_stats)
            evidence["post_compaction_disk_bytes"] = post_compaction_disk
            bytes_before = post_compaction_stats.get("metadata.metadata_redb_compaction_last_success_bytes_before")
            bytes_after = post_compaction_stats.get("metadata.metadata_redb_compaction_last_success_bytes_after")
            run.check(
                "0.2.6 compaction shrank metadata redb from >= 4 MiB",
                isinstance(bytes_before, int)
                and isinstance(bytes_after, int)
                and bytes_before >= COMPACTION_MIN_FILE_BYTES
                and bytes_after < bytes_before,
                f"bytes_before={bytes_before} bytes_after={bytes_after} startup_events={startup_events}",
            )
            run.check(
                "0.2.6 runtime stats confirm result=Compacted after startup compaction",
                post_compaction_stats.get("metadata.metadata_redb_compaction_compacted_total", 0) >= 1
                and post_compaction_stats.get("metadata.metadata_redb_compaction_last_result_compacted") == 1,
                str(evidence["post_compaction_stats"]),
            )

            # Clean stop immediately after compaction (ZERO user writes after compaction).
            c.umount("new")
            run.check(
                "redb files keep their identity across 0.2.6 compaction",
                c.identities(vol) == ids,
                str(c.identities(vol)),
            )
            evidence["post_stop_disk_bytes"] = redb_sizes(c, vol)

            # Read-only stopped-cache probes (skip 0.2.5 `status` so the freshly compacted redb
            # stays byte-identical right up to the moment 0.2.5 `mount` opens it).
            r_before_rollback = stopped_probes_readonly_first(c, "new", vol, run_old_status=False)
            evidence["stopped_before_rollback"] = r_before_rollback
            run.check(
                "0.2.6 post-compaction stop retained unpublished work for 0.2.5 hand-over",
                (r_before_rollback.get("unpublished.new") or 0) > 0
                or (r_before_rollback.get("pending_uploads.new") or 0) > 0,
                str(r_before_rollback),
            )

            # 4. Rollback: published 0.2.5 opens the exact compacted dirty cache, reads every file
            #    (including the pending 24 MiB file and churn survivors), writes, overwrites, deletes,
            #    and drains/publishes to a fresh 0.2.6 client.
            c.mount("old", vol)
            verify_expected(c, "old", expected, absent)
            expected["s2-old/small.txt"] = write_bytes_hashed(
                c.path("s2-old/small.txt"),
                b"written by 0.2.5 after compaction rollback\n",
            )
            expected["s2-old/random-3m.bin"] = write_random_file(c.path("s2-old/random-3m.bin"), 3 * 1024 * 1024)
            expected["shared/overwrite.txt"] = write_bytes_hashed(
                c.path("shared/overwrite.txt"),
                b"overwritten by 0.2.5 after compaction rollback\n" * 100,
            )
            victim = "s1-new/random-3m.bin"
            c.path(victim).unlink()
            expected.pop(victim)
            absent.append(victim)
            verify_expected(c, "old", expected, absent)

            converge_fresh_client(run, fresh, vol, expected, absent)
            c.umount("old")

            run.check(
                "redb files keep their identity across compaction and 0.2.5 rollback",
                c.identities(vol) == ids,
                str(c.identities(vol)),
            )
            drain_after_rollback(run, c, vol, evidence)
            run.check(
                "redb files keep their identity through the whole run",
                c.identities(vol) == ids,
                str(c.identities(vol)),
            )
            return

        # Idle-worker mode: wait hands-off on mount #1 for background_local_metadata_compaction.
        pre_idle_stats = read_runtime_stats(c, "runtime-stats-pre-idle.txt")
        pre_idle_disk = redb_sizes(c, vol)
        evidence["pre_idle_stats"] = summarize_redb_stats(pre_idle_stats)
        evidence["pre_idle_disk_bytes"] = pre_idle_disk
        run.check(
            "0.2.6 metadata redb remains compaction-worthwhile before idle window",
            compaction_worthwhile(pre_idle_stats),
            f"stats={evidence['pre_idle_stats']} disk={pre_idle_disk}",
        )
        compacted_before_idle = pre_idle_stats.get("metadata.metadata_redb_compaction_compacted_total", 0)

        # 3. Wait completely hands-off the mount until background_local_metadata_compaction compacts.
        mount1_log = c.dir / f"mount{c.step}.new.log"
        meta_db = c.root / "meta" / vol / f"{vol}.db"
        idle_started = time.monotonic()
        idle_deadline = idle_started + args.idle_timeout
        last_heartbeat = idle_started
        compacted_attempt: dict[str, object] | None = None
        all_attempts: list[dict[str, object]] = []
        run.say(
            f"entering hands-off idle window (timeout={args.idle_timeout}s; polling {mount1_log.name} only, "
            f"meta_db={os.stat(meta_db).st_size} B)"
        )
        while time.monotonic() < idle_deadline:
            if c.proc.poll() is not None:
                raise RuntimeError(f"0.2.6 mount exited early during idle window (code={c.proc.returncode})")
            text = mount1_log.read_text(encoding="utf-8", errors="replace")
            all_attempts = parse_compaction_attempts(text)
            compacted_attempt = next((a for a in all_attempts if a["result"] == "compacted"), None)
            if compacted_attempt is not None:
                break
            non_compacted = [a for a in all_attempts if a["result"] not in (None, "compacted")]
            if non_compacted and (idle_deadline - time.monotonic()) < 300:
                run.say(f"compaction worker logged non-compacted result with little time left: {non_compacted[-1]}")
                break
            now = time.monotonic()
            if now - last_heartbeat >= 60.0:
                last_heartbeat = now
                elapsed_s = int(now - idle_started)
                run.say(
                    f"idle wait {elapsed_s}s/{args.idle_timeout}s: "
                    f"meta_db={os.stat(meta_db).st_size} B attempts={len(all_attempts)}"
                    + (f" last={all_attempts[-1]['result']}" if all_attempts else "")
                )
            time.sleep(5.0)

        idle_elapsed_s = round(time.monotonic() - idle_started, 1)
        mount1_text = mount1_log.read_text(encoding="utf-8", errors="replace")
        # The loop can exit at the deadline after its last sleep; reparse the final
        # log so a compaction logged during that sleep still counts.
        all_attempts = parse_compaction_attempts(mount1_text)
        if compacted_attempt is None:
            compacted_attempt = next((a for a in all_attempts if a["result"] == "compacted"), None)
        evidence["startup_compactions_mount1"] = parse_startup_compactions(mount1_text)
        evidence["background_compaction_attempts"] = all_attempts
        evidence["idle_wait_seconds"] = idle_elapsed_s

        run.check(
            "0.2.6 background local metadata compaction logged result=compacted",
            compacted_attempt is not None,
            f"elapsed={idle_elapsed_s}s attempts={all_attempts}",
        )
        assert compacted_attempt is not None

        # Read post-compaction runtime stats ONCE (ZERO user writes after compaction!).
        post_compaction_stats = read_runtime_stats(c, "runtime-stats-post-compaction.txt")
        post_compaction_disk = redb_sizes(c, vol)
        evidence["post_compaction_stats"] = summarize_redb_stats(post_compaction_stats)
        evidence["post_compaction_disk_bytes"] = post_compaction_disk
        bytes_before = compacted_attempt["bytes_before"]
        bytes_after = compacted_attempt["bytes_after"]
        run.check(
            "0.2.6 compaction shrank metadata redb from >= 4 MiB",
            isinstance(bytes_before, int)
            and isinstance(bytes_after, int)
            and bytes_before >= COMPACTION_MIN_FILE_BYTES
            and bytes_after < bytes_before,
            f"bytes_before={bytes_before} bytes_after={bytes_after} idle_ms={compacted_attempt['idle_ms']} "
            f"elapsed_ms={compacted_attempt['elapsed_ms']}",
        )
        run.check(
            "0.2.6 runtime stats confirm compaction counter and last_result_compacted",
            post_compaction_stats.get("metadata.metadata_redb_compaction_compacted_total", 0) > compacted_before_idle
            and post_compaction_stats.get("metadata.metadata_redb_compaction_last_result_compacted") == 1
            and post_compaction_stats.get("metadata.metadata_redb_compaction_last_success_bytes_before") == bytes_before
            and post_compaction_stats.get("metadata.metadata_redb_compaction_last_success_bytes_after") == bytes_after,
            str(evidence["post_compaction_stats"]),
        )

        # 4. Clean stop of 0.2.6 immediately after compaction (zero user writes after compaction).
        c.umount("new")
        ids = c.identities(vol)
        post_stop_disk = redb_sizes(c, vol)
        evidence["identities_after_compaction"] = {k: list(v) for k, v in ids.items()}
        evidence["post_stop_disk_bytes"] = post_stop_disk
        run.check("0.2.6 cache has metadata redb and payload index", len(ids) >= 2, str(ids))

        # Read-only stopped-cache probes (skip 0.2.5 `status` so the freshly compacted redb stays
        # byte-identical right up to the moment 0.2.5 `mount` opens it).
        r_after_compaction = stopped_probes_readonly_first(c, "new", vol, run_old_status=False)
        evidence["stopped_after_compaction"] = r_after_compaction

        # 5. Rollback pass 1: 0.2.5 opens the pure post-compaction cache, reads, writes, deletes.
        c.mount("old", vol)
        verify_expected(c, "old", expected, absent)
        expected["s2-old/small.txt"] = write_bytes_hashed(
            c.path("s2-old/small.txt"),
            b"written by 0.2.5 directly after compaction rollback\n",
        )
        expected["s2-old/random-3m.bin"] = write_random_file(c.path("s2-old/random-3m.bin"), 3 * 1024 * 1024)
        expected["shared/overwrite.txt"] = write_bytes_hashed(
            c.path("shared/overwrite.txt"),
            b"overwritten by 0.2.5 directly after compaction rollback\n" * 100,
        )
        victim1 = "s1-new/random-3m.bin"
        c.path(victim1).unlink()
        expected.pop(victim1)
        absent.append(victim1)
        verify_expected(c, "old", expected, absent)
        c.umount("old")
        run.check(
            "redb files keep their identity after pure post-compaction 0.2.5 rollback",
            c.identities(vol) == ids,
            str(c.identities(vol)),
        )
        evidence["stopped_after_pure_rollback"] = stopped_probes_readonly_first(c, "old", vol, run_old_status=False)

        # 6. Dirty hand-over pass: 0.2.6 remounts (running startup compaction too) with throttled uploads
        #    and stops cleanly with pending uploads / unpublished events > 0.
        c.mount("new", vol, ["--upload-limit", str(args.upload_limit)])
        verify_expected(c, "new", expected, absent)
        pending_rel = f"s3-new/pending-{args.pending_mib}m.bin"
        expected[pending_rel] = write_random_file(c.path(pending_rel), args.pending_mib * 1024 * 1024)
        run.say(f"0.2.6 wrote {pending_rel} ({args.pending_mib} MiB random, upload-limit={args.upload_limit} Mbps)")
        c.umount("new")
        run.check(
            "redb files keep their identity after 0.2.6 dirty stop",
            c.identities(vol) == ids,
            str(c.identities(vol)),
        )
        r_before_dirty_rollback = stopped_probes_readonly_first(c, "new", vol, run_old_status=False)
        evidence["stopped_before_dirty_rollback"] = r_before_dirty_rollback
        run.check(
            "0.2.6 dirty stop retained unpublished work for 0.2.5 hand-over",
            (r_before_dirty_rollback.get("unpublished.new") or 0) > 0
            or (r_before_dirty_rollback.get("pending_uploads.new") or 0) > 0,
            str(r_before_dirty_rollback),
        )

        # 7. Rollback pass 2: 0.2.5 mounts the dirty compacted cache (unthrottled), reads every file
        #    including the pending 24 MiB file, writes, deletes, and drains to a fresh 0.2.6 client.
        c.mount("old", vol)
        verify_expected(c, "old", expected, absent)
        expected["s4-old/final.txt"] = write_bytes_hashed(
            c.path("s4-old/final.txt"),
            b"written by 0.2.5 after dirty post-compaction rollback\n",
        )
        victim2 = "s2-old/random-3m.bin"
        c.path(victim2).unlink()
        expected.pop(victim2)
        absent.append(victim2)
        verify_expected(c, "old", expected, absent)

        converge_fresh_client(run, fresh, vol, expected, absent)
        c.umount("old")

        # Confirm no silent cache reset (same device + inode) and drain to 0.
        run.check(
            "redb files keep their identity across compaction and 0.2.5 rollback",
            c.identities(vol) == ids,
            str(c.identities(vol)),
        )
        drain_after_rollback(run, c, vol, evidence)
        run.check(
            "redb files keep their identity through the whole run",
            c.identities(vol) == ids,
            str(c.identities(vol)),
        )
    finally:
        stopped = [cl.stop_quietly() for cl in (c, fresh)]
        if not args.keep_volume:
            if all(stopped):
                code, _ = c.cli("new", ["destroy", vol], "destroy", expect_ok=False, stdin=f"y\n{vol}\n")
                run.check(f"destroy {vol} exits 0", code == 0, f"exit={code}", fatal=False)
            else:
                run.check(f"destroy {vol} skipped: mount process still alive after cleanup", False, fatal=False)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_id", type=base.run_id_arg)
    parser.add_argument("--candidate", default=str(ROOT / f"target/release/studiofs{EXE}"))
    parser.add_argument("--mode", choices=("startup", "idle"), default="startup",
                        help="compaction trigger path: production startup compaction on a churned dirty DB (default) or idle worker wait")
    parser.add_argument("--upload-limit", type=int, default=2, help="0.2.6 dirty-pass upload throttle in Mbps (default: 2)")
    parser.add_argument("--pending-mib", type=int, default=24, help="incompressible pending file size in MiB for dirty hand-over (default: 24)")
    parser.add_argument("--churn-batch-files", type=int, default=1000, help="files created per churn batch (1 in 5 kept)")
    parser.add_argument("--churn-max-batches", type=int, default=12, help="max churn batches before failing")
    parser.add_argument("--target-file-mib", type=int, default=6, help="target metadata redb size in MiB before idling")
    parser.add_argument("--target-frag-mib", type=int, default=2, help="target fragmented bytes in MiB before idling")
    parser.add_argument("--idle-timeout", type=int, default=2400, help="bounded idle wait timeout in seconds (default: 2400)")
    parser.add_argument("--keep-volume", action="store_true", help="skip `destroy` at the end")
    args = parser.parse_args()

    if sys.platform != "win32" and not POSIX:
        sys.exit("this driver mounts WinFSP drive letters or Linux FUSE and macFUSE directories only")

    compat = base.load_compat_matrix()
    old = compat.ensure_published_binary(ROOT, compat.V025_TAG, None, False)
    if old is None:
        sys.exit(f"no published {compat.V025_TAG} binary for this host; rollback verification needs one")

    bin_dir = ROOT / "target/sfs-1161" / args.run_id / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    bins = {"old": bin_dir / f"studiofs-0.2.5{EXE}", "new": bin_dir / f"studiofs-0.2.6{EXE}"}
    shutil.copy2(old, bins["old"])
    shutil.copy2(args.candidate, bins["new"])

    run = Run(args.run_id, bins)
    identity = {k: {"path": str(p), "sha256": base.sha(p.read_bytes())} for k, p in bins.items()}
    identity["candidate_source"] = args.candidate
    for k, p in bins.items():
        identity[k]["version"] = base.run_bounded([str(p), "--version"], f"{k} --version", 60).stdout.strip()
    run.say(f"binaries: {json.dumps(identity)}")
    run.psql(f'CREATE SCHEMA "{run.schema}"')
    ok = False
    evidence: dict[str, object] = {}
    error_detail: str | None = None
    try:
        sequence(run, args, evidence)
        ok = True
    except Exception as exc:
        # Exceptions can carry the DSN or S3 keys (command lines, URLs): redact before persisting.
        error_detail = run.redact(f"{type(exc).__name__}: {exc}")
        run.say(f"ERROR {error_detail}\n{run.redact(traceback.format_exc())}")
    finally:
        failed = [r for r in run.results if not r["ok"]]
        payload = {
            "passed": ok and not any(r["fatal"] for r in failed),
            "error": error_detail,
            "binaries": identity,
            "evidence": evidence,
            "checks": run.results,
            "failed": failed,
        }
        (run.out / "results.json").write_text(json.dumps(payload, indent=1), encoding="utf-8")
        run.psql(f'DROP SCHEMA "{run.schema}" CASCADE')
        run.say(f"done passed={ok} checks={len(run.results)} failed={len(failed)}")
        run.log.close()
    return 0 if ok and not any(r["check"].startswith("destroy ") for r in failed) else 1


if __name__ == "__main__":
    sys.exit(main())
