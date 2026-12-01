# SFS-1143: redb 5 performance and compaction against the 0.2.5 baseline

StudioFS 0.2.6 moves the local metadata engine (`RedbMetaEngine`) and the
payload index (`CacheIndex`) from redb 4.4.0 to redb 5.0.0 (SFS-1138). The
upgrade is for long-term maintenance, not for speed. This report checks that
the upgrade does not slow down local metadata work or grow the local database
files. It does not claim a speedup.

## Method

Both sides run the same probe source on the same machine, storage and
toolchain, in alternating order.

- **redb 4.4.0 side (`redb44`)**: `d5c0660f`, the last `main` commit before the
  SFS-1138 merge. Its `Cargo.lock` resolves redb 4.4.0. SFS-1137 showed that the
  redb tables, payload index and fixtures did not change between `v0.2.5` and
  this line, so this side measures 0.2.5 redb behavior.
- **redb 5 side (`redb5`)**: this branch. The workspace resolves redb 5.0.0.
  redb 4.4.0 is also in the lock file, but only as the `redb_44` dev-dependency
  that the compatibility tests use.

`tools/perf/sfs-1143-redb-ab.py` creates a disposable worktree for the
baseline under `target/sfs-1143/`, copies the probe files into it unchanged,
builds release-profile test binaries for both sides in separate target
directories, and records their SHA-256 values. It then runs each probe as its
own process: trial 1 runs redb44 first, trial 2 runs redb5 first, and so on.
For each process it records wall time and peak RSS.

Probes (all `#[ignore]`; they check correctness and report timings without
asserting them):

| Probe | Source | Measures |
|---|---|---|
| `meta-ops` | `crates/studiofs-meta/src/redb_engine/tests/redb_perf_ab.rs` (same file on both sides) | `create_file`, full `readdir` of 2,000 entries, `lookup`+`getattr`, relaxed commit (`set_attr`), durable commit (`set_attr` + `sync_local_metadata`), cross-directory `rename_atomic`, `unlink`, batched replica import (`apply_replica_events_to_base`, 512 events per batch), local journal replay reads (`read_events_range`, 1,024-event pages), Balanced compaction, inserts after compaction, file size and fragmentation at each step, restart (`RedbMetaEngine::open`, 20 times) |
| `cache-scan` | `crates/studiofs-cache/src/payload_index_perf_ab.rs` (same file on both sides) | 65,536-object payload index: `upsert_many` batches, dirty-replay page scans (`dirty_uploading_entries_page`), eviction page scans (`eviction_candidates_page_stats`), `mark_uploading`+`mark_uploaded`, closed file size, restart (`CacheIndex::open`, 20 times) |
| `churn` | existing SFS-733/SFS-737 `local_metadata_churn_redb_growth_workload` with the SFS-1137 timing lines, `STUDIOFS_REDB_CHURN_FILES=1024`, `STUDIOFS_REDB_CHURN_COMPACT=1` (unchanged between sides) | per-file churn time per cycle, file size and fragmentation per checkpoint, Balanced compaction duration and result size, `lookup`+`getattr` and `set_attr` latency after compaction, dirty reopen |
| `compaction-modes` | `crates/studiofs-meta/src/redb_engine/tests/redb5_compaction_modes.rs` (redb 5 only) | `CompactionMode::Balanced` vs `Maximum` on two copies of one churned database: passes, duration, reclaimed bytes, file size after 2,000 later inserts, insert latency after compaction. The two modes run in alternating order. |

The probes measure the local redb layer only: no mount, no FUSE, macFUSE or
WinFSP bridge, no PostgreSQL and no S3. A difference in these numbers is
therefore local metadata or payload-index speed, not a remote or bridge
bottleneck. Mounted p95/p99 latency is covered by the platform release
verification issues (SFS-1144, SFS-1145, SFS-1146) that this issue blocks.

## Thresholds (declared before the results)

For each metric, compare the medians across trials. The baseline noise is
`(max - min) / median` of the redb44 trials. The limit is the larger of the
baseline noise and the threshold below.

| Metric kind | Threshold |
|---|---|
| p50 latency, per-operation time, throughput-like totals | 10% |
| p95 latency | 15% |
| p99 latency | 25% |
| Durations of compaction, restart/reopen, journal replay, process wall time | 20% |
| File sizes (physical, fragmented), peak RSS | 10% |
| Single worst sample (`max_us`), reclaimed bytes, row/page counts | Report only |

A metric is a **candidate regression** only when all three hold: the redb5
median is worse than the redb44 median by more than the limit, the redb5 range
does not overlap the redb44 range (redb5 min > redb44 max), and the metric is
gated. Each candidate regression must be investigated and then fixed, or
explicitly accepted with a reason in this report, before release. Results on
the other side of the limit are reported as improvements, without any claim
about why they happened.

For Balanced vs Maximum, Maximum counts as a "meaningful practical benefit"
only if it reclaims at least 10% more bytes than Balanced on the same copy,
in every trial, and its later inserts are not slower beyond the p50 threshold.

## Reproduce

From the repository root, with Python 3 and the workspace toolchain:

    python3 tools/perf/sfs-1143-redb-ab.py prepare
    python3 tools/perf/sfs-1143-redb-ab.py build
    python3 tools/perf/sfs-1143-redb-ab.py run --trials 6
    python3 tools/perf/sfs-1143-redb-ab.py summarize

On Windows, use `py -3` in place of `python3`. Peak memory is peak RSS from
`os.wait4` on Unix and the child's `PeakWorkingSetSize` on Windows. The script writes `build-identity.json`,
`process-stats.json`, `logs/`, `summary.json` and `summary.md` under
`target/sfs-1143/`. `run` first moves any earlier `process-stats.json` and
`logs/` together into a timestamped `archive-*` directory, so `summarize`
reads only the latest run. `summarize` checks that every metric has matching
logs and the same complete trial count on every expected side of its probe. A
metric with missing values, unequal trial counts, or no matching logs is listed
as `INCOMPLETE ...` and gets no verdict. Remove the baseline worktree afterwards with
`git worktree remove --force target/sfs-1143/baseline-src`.

## Results (macOS, 2026-11-30)

### Host and build identity

- Host: Apple M5 (arm64), 16 GiB RAM, macOS 27.2.1 (26B131), on AC power,
  low-power mode off. The repository and `target/` are on an external USB APFS
  volume. Each probe ran warm: the OS page cache stayed in place between
  processes, and every probe created a fresh database in
  `target/test-tmp/` (or copied the database it measures).
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), `--release --locked`.
- redb44 side: source `d5c0660f`, plus the two uncommitted copies of the same-source
  probes; redb 4.4.0. Test binary SHA-256 values: `studiofs-meta`
  `bd274a4df8e8774c669041e65349bf9631e924461e2ddef476e3733665d4d3e4`,
  `studiofs-cache` `563a4d043abd410911e57f43669a075128e382a14b7fa293fc1f021a3c9af42b`.
- redb5 side: source `d56047c4` (this branch, probes committed); redb 5.0.0.
  `studiofs-meta` `afb977453452c7ef9c6b8f2e19362f81c7fa74b815d8f10f625e2f2e3c5995ca`,
  `studiofs-cache` `4fe712641fe2dbf2abe5762515a6df663e82988fd439ad6db269dba50545657d`.
- Six alternating trials, 42 probe processes. All passed. Each value below is
  the median [min–max] of the six per-trial values. Latency percentiles are
  computed within each run first. Every per-trial value for every metric is in
  [`sfs-1143-redb5-raw.csv`](sfs-1143-redb5-raw.csv).

### Local metadata (`meta-ops`, 2,000 files)

| Metric (µs unless stated) | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| create_file p50 / p95 / p99 | 42.3 / 46.0 / 50.9 | 40.5 / 45.1 / 51.8 | −4.3% / −1.9% / +1.8% | ok |
| readdir of 2,000 entries p50 | 898 [886–938] | 889 [870–917] | −1.0% | ok |
| lookup+getattr p50 | 2.38 [2.33–2.42] | 2.08 [2.04–2.17] | −12.6% | improved |
| relaxed commit (`set_attr`) p50 / p99 | 24.0 / 35.4 | 23.1 / 39.9 | −3.7% / +12.7% | ok |
| durable commit (`set_attr` + barrier) p50 / p99 | 6,080 / 8,766 | 5,897 / 8,477 | −3.0% / −3.3% | ok |
| rename across directories p50 / p99 | 42.9 / 57.7 | 40.6 / 60.1 | −5.5% / +4.3% | ok |
| unlink p50 / p99 | 47.5 / 60.9 | 44.0 / 61.5 | −7.4% / +0.9% | ok |
| replica import, 512 events per batch, p50 | 3,405 [3,354–3,430] | 3,203 [3,154–3,218] | −5.9% | ok |
| journal replay, 1,024-event page, p50 | 76.7 [74.4–77.7] | 73.7 [73.5–76.3] | −3.9% | ok |
| Balanced compaction | 185 ms [164–196] | 173 ms [166–179] | −6.6% | ok |
| create_file after compaction p50 | 46.9 | 44.6 | −5.0% | ok |
| restart (`RedbMetaEngine::open`) p50 | 4,316 [4,172–4,829] | 4,892 [4,155–5,196] | +13.3% | ok (limit 20%) |
| file before compaction | 8,425,472 B | 6,688,768 B | −20.6% | improved |
| fragmented bytes before compaction | 4,392,954 B | 2,656,250 B | −39.5% | improved |
| file after compaction / after inserts / closed | 3,919,872 / 7,835,648 / 7,835,648 B | identical | 0% | ok |
| peak RSS of the process | 26.3 MB | 26.0 MB | −0.9% | ok |

### Payload index (`cache-scan`, 65,536 objects)

| Metric (µs unless stated) | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| `upsert_many`, 512 objects per batch, p50 / p99 | 5,943 / 9,425 | 6,019 / 9,196 | +1.3% / −2.4% | ok |
| dirty-replay page (1,024 entries) p50 | 148 [141–181] | 147 [138–159] | −0.8% | ok |
| eviction scan page (1,024 rows) p50 / p99 | 285 / 342 | 296 / 378 | +4.0% / +10.4% | ok |
| `mark_uploading`+`mark_uploaded` (durable) p50 | 6,362 [6,276–6,430] | 6,857 [6,635–6,913] | +7.8% | ok (limit 10%) |
| restart (`CacheIndex::open`) p50 | 4,635 | 4,878 | +5.2% | ok |
| closed file | 10,948,608 B | 8,916,992 B | −18.6% | improved |
| peak RSS of the process | 20.1 MB | 20.2 MB | +0.6% | ok |

`mark_uploading`+`mark_uploaded` is the only payload-index metric that got
slower in every trial (redb5 min 6,635 µs > redb44 max 6,430 µs), but by
+7.8%, under the 10% limit. The step is two durable commits, so on this host
it is dominated by `F_FULLFSYNC`. It is recorded as a delta to watch in the
Windows run, not as a regression.

### SFS-733/SFS-737 churn workload (1,024 files per cycle, compaction on)

| Metric | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| fresh database (`initial` checkpoint) | 1,056,768 B | 143,360 B | −86.4% | improved (redb 4.6 small initial file) |
| per-file churn time, cycles 0–3 | 518 / 518 / 511 / 523 µs | 493 / 471 / 490 / 476 µs | −4% to −9% | ok |
| file at cycle-0003 | 8,425,472 B | 8,916,992 B | +5.8% | ok |
| fragmented bytes, cycles 0–3 | 339,500 / 579,447 / 3,049,443 / 1,171,405 | 462,380 / 980,429 / 3,526,627 / 1,812,429 | +16% to +69% | candidate → accepted, see below |
| Balanced compaction duration | 166 ms [157–190] | 189 ms [185–213] | +14.0% | ok (limit 20%) |
| file after compaction | 7,110,656 B | 7,110,656 B | 0% | ok |
| fragmented bytes after compaction | 261,245 B (6 of 6 trials) | 261,245 B (1 of 6 trials) | — | incomplete, see below |
| file after 2,000 `set_attr` writes and close / after dirty reopen | 14,209,024 B | 14,209,024 B | 0% | ok |
| dirty reopen | 6.6 ms | 6.1 ms | −7.5% | ok |
| lookup+getattr p50 | 2.9 µs | 2.6 µs | −10.3% | improved |
| `set_attr` p50 / p95 / p99 | 20.7 / 25.5 / 28.7 µs | 21.4 / 29.5 / 33.7 µs | +3.1% / +15.9% / +17.5% | p95 candidate → not reproduced, see below |

The redb 4.4.0 churn numbers match the SFS-1137 Windows reference for every
size-based value: 1,056,768 B initial, 8,425,472 B at cycle-0003, 7,110,656 B
after compaction, 14,209,024 B after the later writes. So this baseline line
reproduces SFS-1137's redb behavior.

### Candidate regressions and their resolution

1. **Churn fragmented bytes during cycles (+16% to +69%): accepted, not a data
   layout change.** At cycle-0003 both sides store the same data:
   `stored_bytes` 6,319,866, `metadata_bytes` 528,697, 1,703 leaf pages and 31
   branch pages. redb 5 even uses 34 fewer allocated pages (1,798 vs 1,832).
   The file is 120 pages larger, though, so it has 154 more free pages:
   154 × 4,096 = 630,784 B, which is exactly the fragmented-bytes difference
   (1,810,381 − 1,179,597 in trial 1). redb's `fragmented_bytes` counts free
   space in the file, so this is file-growth headroom. It follows from the
   redb 4.6 change that "a new database starts at 72 KiB … and grows as it is
   written to", which changes the growth increments. Physical size stays
   within the 10% limit (+5.8%), compaction ends at the same 7,110,656 B, and
   the `meta-ops` workload shows the opposite effect (−20.6% file, −39.5%
   fragmented). It also does not change when the background compactor fires.
   `local_redb_compaction_worthwhile` needs ≥ 4 MiB, ≥ 1 MiB fragmented and
   ≥ 25% fragmented. The fragmented share is 16.1% / 13.7% / 36.1% / 14.0% on
   redb 4.4.0 and 20.7% / 22.0% / 39.5% / 20.3% on redb 5, so both trigger at
   cycle-0002 only.
2. **Churn `set_attr` p95 (+15.9%, +4 µs): not reproduced.** A focused rerun of
   only the churn probe, eight alternating runs per side, gave: with
   compaction, p50 20.45 → 21.20 µs (+3.7%), p95 26.95 → 28.00 µs (+3.9%) and
   p99 29.30 → 32.85 µs (+12.1%), with overlapping ranges. Without compaction,
   p95 22.50 → 24.70 µs (+9.8%), also with overlapping ranges, under the 15%
   limit. The `meta-ops` relaxed commit, which is the same `set_attr` path,
   is within limits in the main run (p50 −3.7%, p95 +3.8%). Run-level wall time
   of the churn process improved by 5.1%.

3. **Churn page statistics after compaction are missing in 5 of 6 redb 5
   trials: incomplete sample, timing artifact, not a regression.** The
   post-compaction checkpoint printed `allocated_pages` and `fragmented_bytes`
   as `None`, so the earlier summary compared one redb 5 value with six redb
   4.4.0 values. The runner now reports such a metric as incomplete (see
   Reproduce). Page statistics are best-effort: `local_storage_diagnostics`
   reads them only if it can `try_lock` the engine's `write_txn_lock`.
   Temporary instrumentation (not committed) showed what happens. The
   relaxed-durability worker fires its barrier about once per second. Its next
   barrier woke 1.5 ms after compaction started, took `write_txn_lock`, waited
   on the database read lock for the whole compaction (about 200 ms), and then
   committed. The diagnostics call that follows compaction ran 15 µs after the
   barrier finished committing, while it still held the mutex, so `try_lock`
   failed. In the same run, `db.try_read()` and `begin_write()` both
   succeeded. The barrier after compaction takes about 2 ms on both versions
   (five rounds each), so redb 5 does not make it slower. Whether the sample
   is lost depends on when compaction starts relative to the 1 s barrier
   tick, and the redb 5 churn cycles are 5–9% faster, which moved compaction
   into that window at 1,024 files. Changing the file count moves the phase
   (four runs each, post-compaction page statistics present):

   | files per cycle | 768 | 900 | 1,024 | 1,150 | 1,300 |
   |---|---|---|---|---|---|
   | redb 4.4.0 | 4/4 | 3/4 | 4/4 | 4/4 | 4/4 |
   | redb 5.0.0 | 4/4 | 4/4 | 0/4 | 4/4 | 4/4 |

   redb 4.4.0 loses the sample the same way when the phase lines up (900
   files). Production is not affected by this ordering: after a successful
   compaction, the background compaction worker only logs
   `last_success_bytes_before`, `last_success_bytes_after` and
   `physical_file_bytes` (none of which depend on page statistics or
   `write_txn_lock`) before entering its cooldown, and it does not read or
   retry post-compaction page statistics. Before compaction, when deciding
   whether compaction is worthwhile, incomplete page statistics are retried on
   the next poll
   (`local_redb_compaction_retries_incomplete_diagnostics_on_next_poll`). The
   one complete redb 5 sample equals the redb 4.4.0 value (261,245 B), and
   the `meta-ops` probe has complete post-compaction page statistics on both
   sides, with identical values (967,850 B fragmented).

No unexplained regression above the declared limits remains on this host.

### Balanced vs Maximum compaction (redb 5 only)

Two copies of one churned database: 4,096 files created, `set_attr`, renamed,
and seven of eight unlinked. Each mode ran once per trial, alternating order.

| | Balanced | Maximum |
|---|---|---|
| passes until `compact` returns false | 1 | 1 |
| duration | 68.3 ms [62.8–73.5] | 84.6 ms [75.6–90.4] (+23.9%) |
| file 4,280,320 B → | 2,564,096 B | 2,494,464 B |
| reclaimed | 1,716,224 B | 1,785,856 B (+4.1%, 17 pages) |
| fragmented bytes after reopen | 2,635,241 B | 2,496,550 B |
| file after 2,000 later inserts | 5,124,096 B | 4,984,832 B (−2.7%) |
| later insert p50 / p99 | 43.6 / 53.6 µs | 43.8 / 58.4 µs |

The byte values are identical in all six trials. Maximum reclaims 4.1% more
than Balanced, which is under the 10% benefit bar declared above, and takes
23.9% longer. Later inserts are no faster. Maximum therefore shows no
meaningful practical benefit here, so no follow-up proposal is made. The
shipping runtime keeps `CompactionMode::Balanced`
(`crates/studiofs-meta/src/redb_engine/gc.rs`, single `compact` call behind
`try_write`).

### Balanced keeps the existing compaction behavior

These tests ran and passed on this branch:

- `cargo test --locked -p studiofs-meta --lib local_storage_compaction`: 5
  passed. Covers the active-read-transaction skip, the recorded skip reasons
  (active transaction, database lock contention), error counting and the
  no-work result.
- `cargo test --locked -p studiofs-meta --lib local_storage_diagnostics_track_delete_and_compaction`: 1 passed.
- `cargo test --locked -p studiofs-vfs --lib compaction`: 17 passed. Covers
  scheduling thresholds, retry of incomplete diagnostics, the idle window,
  bounded backoff and cooldown, the compaction-join lifecycle and read-only
  mounts.

### Probe race found during the investigation

The `churn` probe's explicit compaction failed with
`explicit compaction was skipped: SkippedBusy` in 2 of about 70 redb 5 runs
during the investigation. A later batch of 40 runs per side had no failures
(0/40 on redb 4.4.0, 0/40 on redb 5). The cause is the engine's
relaxed-durability worker (`studiofs-redb-durability`). Its periodic
`Durability::Immediate` barrier holds `write_txn_lock` and a database read
guard, so a compaction that lands in that window cannot take `try_write` and
reports `DatabaseLockContended`. That is the designed busy-skip outcome, and
the code involved is the same on both sides. It is a race in the measurement
probe, not a redb 5 regression. The shared SFS-733 workload stays unchanged
so it remains comparable with SFS-1137. The runner reruns a probe only when
it fails with this exact busy-skip message, at most twice, and records
the rerun count per probe in process-stats.json. The six-trial run in this report needed none.

The `meta-ops` probe hit the same race when run directly with `cargo test`,
outside the runner. It now compacts through `compact_local_storage_quiesced`,
which runs `sync_local_metadata` before the compaction and retries once after
a second sync, only when the skip reason is `DatabaseLockContended`. The
second sync queues behind the in-flight barrier on `write_txn_lock`, so the
retry is uncontended. The syncs are untimed, so `compaction_balanced`
excludes that durability work. This differs from the six-trial results above,
which were collected before the change, but both sides use the same probe
file. The `churn` probe keeps the unchanged SFS-733 workload and relies on
the runner rerun.

### Not covered on this host

- **Windows.** No Windows host was reachable from this session, so the
  numbers above are macOS only. SFS-1144 ran the Windows trials later; see
  [Results (Windows, 2026-12-01)](#results-windows-2026-12-01). Do not compare
  timings across hosts.
- **Linux.** Same commands; not run.
- **Mounted p95/p99 latency** through FUSE or macFUSE is not measured by these
  local probes. It belongs to SFS-1145 and SFS-1146. SFS-1144 measured WinFSP;
  see [Mounted WinFSP latency](#mounted-winfsp-latency-sfs-1144-windows).
  SFS-1146 measured macFUSE on this host; see
  [Mounted macFUSE latency](#mounted-macfuse-latency-sfs-1146-macos).
- **Cold-cache runs** (OS page cache dropped between processes) were not done.

## Results (Windows, 2026-12-01)

Run for SFS-1144 on the SFS-1137 reference host with the same four commands
under "Reproduce", using `py -3` and `--trials 6`.

### Host and build identity

- Host: Intel Core Ultra 9 275HX, 95 GiB RAM, Windows 11 Pro 10.0.26300, the
  "Balanced" power scheme. The repository and `target/` are on NTFS on NVMe.
  The probes ran warm, as on macOS, with nothing else running.
- Toolchain: rustc 1.100.0 (0ef1bc386 2026-11-09), `--release --locked`.
- redb44 side: source `d5c0660f` plus the copied probe files; redb 4.4.0.
  Test binary SHA-256 values: `studiofs-meta`
  `4a60a1a2b4410314fc0dcea8c3881497369308d5a655f49fe7cb0b14e3d6f135`,
  `studiofs-cache` `d5b5ed6b8ed4ad064383c5963d0e5d3fd82c03bf29ff7943cabaad5a397dda68`.
- redb5 side: source `521221f7`, clean, the same product sources as the
  `ff70a01b` release candidate; redb 5.0.0. `studiofs-meta`
  `d3896b87f76c27febcdab6732b72f79395342973df65e495f555686cfc26f554`,
  `studiofs-cache` `e44541893de76ad4fc7946cf3cd070b734cc9d6d8b152fac132ba86a8b76589e`.
- Six alternating trials, 42 probe processes, all passed with no busy-skip
  reruns. On Windows, the runner now records peak memory as the child's
  `PeakWorkingSetSize`, which the "peak working set" rows show. Each value is
  the median [min–max] of the six per-trial values. The full table is
  `target/sfs-1143/summary.md`.

### Local metadata (`meta-ops`, 2,000 files, Windows)

| Metric (µs unless stated) | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| create_file p50 / p95 / p99 | 63.9 / 132 / 182 | 71.0 / 183 / 285 | +11.0% / +38.7% / +56.6% | ok (limits 37% / 67% / 93%, from baseline noise) |
| readdir of 2,000 entries p50 | 1,712 [1,664–1,992] | 1,829 [1,696–2,020] | +6.8% | ok |
| lookup+getattr p50 / p95 | 3.85 / 4.35 | 5.15 / 12.45 | +33.8% / +186% | ok (ranges overlap: redb44 max 10.1 / 10.4) |
| relaxed commit (`set_attr`) p50 / p99 | 37.9 / 129 | 37.7 / 138 | −0.5% / +6.9% | ok |
| durable commit (`set_attr` + barrier) p50 / p99 | 1,055 / 1,718 | 995 / 1,935 | −5.7% / +12.6% | ok |
| rename across directories p50 / p99 | 73.5 / 219 | 72.3 / 257 | −1.6% / +17.3% | ok |
| unlink p50 / p99 | 81.0 / 263 | 90.3 / 341 | +11.6% / +29.7% | ok (limits 23% / 62%) |
| replica import, 512 events per batch, p50 | 6,699 | 6,623 | −1.1% | ok |
| journal replay, 1,024-event page, p50 | 133 | 127 | −4.3% | ok |
| Balanced compaction | 28.6 ms | 30.0 ms | +4.6% | ok |
| restart (`RedbMetaEngine::open`) p50 | 6,123 | 5,797 | −5.3% | ok |
| file before compaction / fragmented | 8,425,472 / 4,392,954 B | 6,688,768 / 2,656,250 B | −20.6% / −39.5% | improved |
| file after compaction / after inserts / closed | 3,919,872 / 7,835,648 / 7,835,648 B | identical | 0% | ok |
| peak working set | 21.3 MB | 21.6 MB | +1.2% | ok |

### Payload index (`cache-scan`, 65,536 objects, Windows)

| Metric (µs unless stated) | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| `upsert_many`, 512 objects per batch, p50 / p99 | 2,029 / 4,051 | 1,832 / 3,793 | −9.7% / −6.4% | ok |
| dirty-replay page (1,024 entries) p50 | 238 | 221 | −7.2% | ok |
| eviction scan page (1,024 rows) p50 / p99 | 466 / 882 | 451 / 896 | −3.1% / +1.6% | ok |
| `mark_uploading`+`mark_uploaded` (durable) p50 | 1,272 [1,140–1,313] | 1,258 [1,219–1,510] | −1.1% | ok |
| restart (`CacheIndex::open`) p50 | 5,607 | 5,735 | +2.3% | ok |
| closed file | 10,948,608 B | 8,916,992 B | −18.6% | improved |
| peak working set | 15.5 MB | 15.5 MB | −0.1% | ok |

On macOS, `mark_uploading`+`mark_uploaded` was slower in every trial (+7.8%).
That does not happen on Windows: −1.1%, with overlapping ranges.

### SFS-733/SFS-737 churn workload (1,024 files per cycle, compaction on, Windows)

| Metric | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| fresh database (`initial`) | 1,056,768 B | 143,360 B | −86.4% | improved |
| per-file churn time, cycles 0–3 | 1,013 / 1,024 / 1,074 / 1,168 µs | 1,234 / 1,116 / 1,218 / 1,259 µs | +21.9% / +9.0% / +13.4% / +7.8% | ok (limits 28% / 22% / 18% / 10%) |
| file at cycles 1–3 | 4,214,784 / 8,425,472 / 8,425,472 B | 4,460,544 / 8,916,992 / 8,916,992 B | +5.8% | ok |
| fragmented bytes, cycles 1–3 | 499,575 / 2,924,515 / 1,083,341 | 749,431 / 3,385,315 / 1,593,293 | +50% / +16% / +47% | candidate → accepted, see below |
| fragmented bytes, cycle 0 | 5 of 6 trials | 6 of 6 trials | — | incomplete (redb44 trial 6 lost the sample) |
| Balanced compaction duration | 39.1 ms | 39.6 ms | +1.2% | ok |
| file and fragmented bytes after compaction | 7,110,656 / 261,245 B | identical (6 of 6 trials on both sides) | 0% | ok |
| file after 2,000 `set_attr` writes and close | 14,209,024 B | 14,211,072 B [14,209,024–14,213,120] | +0.0% | ok |
| dirty reopen | 9.5 ms | 11.7 ms | +23.8% | ok (limit 93%) |
| `set_attr` p50 / p95 / p99 | 29.9 / 56.8 / 93.1 µs | 31.2 / 71.2 / 123 µs | +4.4% / +25.4% / +32.3% | ok (limits 17% / 68% / 71%) |
| process wall time | 4.56 s [4.14–4.79] | 5.13 s [4.82–7.66] | +12.4% | ok (limit 20%) |

The size values match the macOS run and SFS-1137. Only the redb 4.4.0
cycle-0 file differs: 4,214,784 B in five trials and 2,109,440 B in one.

**Fragmented bytes during cycles: accepted for the same reason as on macOS
(item 1 above).** In trial 1 at cycle-0003, both sides store the same data:
`stored_bytes` 6,319,866, `metadata_bytes` 528,697, 1,703 leaf pages and 31
branch pages. The redb 5 file is 120 pages larger (491,520 B) and allocates
20 more pages (1,869 vs 1,849), so it has 100 more free pages. That is
409,600 B, exactly the fragmented-bytes difference (1,519,565 − 1,109,965).
Physical size stays inside the 10% limit, and compaction ends at the same
7,110,656 B and 261,245 B fragmented. Because redb 5 reports more fragmented
bytes for the same data, mounted local compaction, which is gated on
fragmented bytes and their ratio, may trigger somewhat sooner with 0.2.6.

**The missing cycle-0 sample** is the best-effort page-statistics timing
described in item 3 above. This time it hit the redb 4.4.0 side, which shows
it is not specific to redb 5.

**Slower in every trial, within the limit:** churn per-file time in cycle 3
(+7.8%, redb5 min 1,231 µs > redb44 max 1,200 µs, limit 10%) and the churn
process wall time (+12.4%, 4.82 s > 4.79 s, limit 20%). No other timing is
slower in every trial. Other rows have medians more than 10% worse: the
`create_file` and `lookup+getattr` tails, `unlink`, and churn cycles 0 and 2.
In all of them, the ranges overlap and baseline noise on this host is large
(limits 18–409%). They are recorded as deltas to watch, not as regressions.
These are microsecond-scale local probes. For mounted WinFSP latency, see
[Mounted WinFSP latency](#mounted-winfsp-latency-sfs-1144-windows) below.

### Balanced vs Maximum compaction (redb 5 only, Windows)

| | Balanced | Maximum |
|---|---|---|
| passes | 1 | 1 |
| duration | 24.4 ms [22.1–27.1] | 29.3 ms [25.0–38.2] (+20.3%) |
| file after compaction | 2,564,096 B | 2,494,464 B |
| reclaimed (median) | 1,835,008 B | 1,904,640 B (+3.8%) |
| file after 2,000 later inserts | 5,124,096 B | 4,984,832 B (−2.7%) |
| later insert p50 / p99 | 64.5 / 258 µs | 64.8 / 231 µs |

The byte results after compaction are the same as on macOS. On this host,
the size of the churned copy before compaction varied between trials
(3,346,432 to 4,399,104 B), so reclaimed bytes vary too. Maximum still
reclaims less than 10% more and is slower, so the Balanced decision stands.

### Mounted WinFSP latency (SFS-1144, Windows)

Same host, 2026-12-01. `studiofs bench <drive>:\ --report <file>` ran against
the published v0.2.5 binary (SHA-256
`3209db3985bf0a83ea3c87920e9a873bf3419aa3d3da3d7c75dbcaf6146eb74c`) and the
0.2.6 candidate built from a clean `ff70a01b` (`studiofs 0.2.6-dev.9`, SHA-256
`a8779d52fb579533558ea09ab552c90bdbfd39630425dc44ffa4b03bc36c5bd4`). Each
trial used a new volume in the `.env` RustFS bucket and PostgreSQL (disposable
schema), a fresh client root and a fresh `--cache-dir`, then `init`, `mount`,
`bench`, `umount` and `destroy` with the binary under test. The order
alternated: 0.2.5, 0.2.6 / 0.2.6, 0.2.5 / 0.2.5, 0.2.6. All six runs and
`destroy` calls exited 0. Each bench wrote 1,000 small files, 80 medium files
and one 4.2 GB file, and took 61–78 s. The reports are in
`target/sfs-1144/upgrade/bench/<version>-<trial>/bench.json`. To reproduce:
`py -3 tools\release\sfs1144_mounted_bench.py bench --bin-dir target\sfs-1144\upgrade\r5\bin`.

Values are the median of three trials; the last two columns are the p99
ranges. `stat` is the report's `small_file_stats` phase; the others are
`public_bench` phases.

| Phase (ms) | 0.2.5 p50 / p95 / p99 | 0.2.6 p50 / p95 / p99 | Δ p95 / p99 | 0.2.5 p99 range | 0.2.6 p99 range |
|---|---|---|---|---|---|
| stat (1,000 files) | 0.131 / 0.243 / 0.368 | 0.158 / 0.294 / 0.392 | +21% / +7% | 0.344–0.432 | 0.386–0.751 |
| small-file write (1,000) | 7.61 / 18.0 / 35.1 | 8.83 / 17.7 / 31.5 | −2% / −10% | 28.9–88.7 | 30.6–34.7 |
| medium-file write (80) | 11.8 / 21.3 / 27.6 | 13.1 / 19.7 / 20.1 | −7% / −27% | 22.4–144 | 19.9–25.8 |
| read during upload (1,081) | 3.46 / 8.79 / 11.4 | 3.62 / 9.15 / 12.9 | +4% / +13% | 11.4–24.2 | 11.8–13.3 |
| first read (1,081) | 3.11 / 6.13 / 7.79 | 3.17 / 6.12 / 7.80 | 0% / 0% | 7.23–9.03 | 7.73–8.24 |
| hot read (1,081) | 3.13 / 6.03 / 7.95 | 3.19 / 6.82 / 8.45 | +13% / +6% | 7.36–9.05 | 7.79–8.79 |
| pseudo-random read (1,081) | 3.14 / 5.91 / 7.86 | 3.14 / 6.16 / 7.95 | +4% / +1% | 7.45–7.91 | 7.56–8.14 |
| sequential medium read (80) | 5.66 / 8.49 / 8.81 | 5.78 / 9.55 / 10.3 | +12% / +16% | 8.62–9.94 | 9.92–11.5 |

Only `stat` p95 is slower in every trial: 0.2.6 0.289–0.525 ms against 0.2.5
0.232–0.260 ms, about +0.05 ms at the median. That matches the slower
`lookup+getattr` tail in the local probes above. All other rows have
overlapping ranges, and write tails are lower on 0.2.6. With three trials per
side these are deltas to watch, not regressions; no mounted p99 moved by more
than about 1.5 ms.

No unexplained regression above the declared limits remains on Windows.

## Results (Linux, WSL2, 2026-12-01)

Run for SFS-1145 with the same four commands under "Reproduce", using
`python3` and `--trials 6`.

### Host and build identity

- Host: WSL2 Linux kernel `6.6.114.1-microsoft-standard-WSL2`, Ubuntu 24.04.5
  LTS, on the same Intel Core Ultra 9 275HX machine as the Windows run, with
  24 logical CPUs and 46 GiB RAM given to the VM. The repository and
  `target/` are on the VM's ext4 root filesystem. This is a real Linux kernel
  and filesystem, but not bare metal: the virtual disk and VM scheduling add
  noise. The probes ran warm with nothing else running.
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), `--release --locked`.
- redb44 side: source `d5c0660f` plus the copied probe files; redb 4.4.0.
  `studiofs-meta` `631c0c6acc8da6294088152c6a2bd9a5d2efa67666c409433609ef2bf6459cd0`,
  `studiofs-cache` `c255eb3f9e891f23817a7ecadc8be7022d2cd4ae003ba15ed827e707f547881b`.
- redb5 side: source `07abb886`, clean, the same product sources as the
  `5c6bdd04` release candidate; redb 5.0.0. `studiofs-meta`
  `0084894e5b1ce8fe597da722cc494ff667b77d784c31ff93a0181480b6e44c10`,
  `studiofs-cache` `12549617358c3bd11483286d495e1ede708aa379a12a8a6f2a8b38506b14cfb2`.
- Six alternating trials, 42 probe processes, all passed with no busy-skip
  reruns. Peak memory is peak RSS from `os.wait4`. Each value is the median
  [min–max] of the six per-trial values. The full table is
  `target/sfs-1143/summary.md`.

Baseline noise on this host is high. Several timings are bimodal across
trials (durable commit p50 755–2,650 µs on the redb44 side), so the
noise-derived limits are wide.

### Local metadata (`meta-ops`, 2,000 files, Linux)

| Metric (µs unless stated) | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| create_file p50 / p95 / p99 | 54.8 / 72.1 / 129 | 59.5 / 86.3 / 153 | +8.6% / +19.8% / +18.8% | ok |
| readdir of 2,000 entries p50 | 1,265 | 1,241 | −1.9% | ok |
| lookup+getattr p50 / p95 | 3.00 / 3.20 | 2.90 / 3.12 | −3.3% / −2.7% | ok |
| relaxed commit (`set_attr`) p50 / p99 | 39.0 / 93.7 | 69.2 / 156 | +77.2% / +66.0% | ok (limits 100% / 84%, ranges overlap) |
| durable commit (`set_attr` + barrier) p50 / p99 | 1,543 / 5,026 | 2,599 / 6,147 | +68.4% / +22.3% | ok (limits 123% / 133%) |
| rename across directories p50 / p99 | 60.0 / 162 | 90.0 / 246 | +49.9% / +51.8% | ok (limits 101% / 129%) |
| unlink p50 / p99 | 68.1 / 202 | 65.1 / 157 | −4.4% / −22.1% | ok |
| replica import, 512 events per batch, p50 | 5,005 | 5,064 | +1.2% | ok |
| journal replay, 1,024-event page, p50 | 135 | 121 | −10.4% | ok |
| Balanced compaction | 96.7 ms | 148.6 ms | +53.7% | ok (limit 125%) |
| restart (`RedbMetaEngine::open`) p50 | 2,580 | 4,193 | +62.5% | ok (limit 138%) |
| file before compaction / fragmented | 8,425,472 / 4,392,954 B | 6,688,768 / 2,656,250 B | −20.6% / −39.5% | improved |
| file after compaction / after inserts / closed | 3,919,872 / 7,835,648 / 7,835,648 B | identical | 0% | ok |
| peak RSS | 22.8 MB | 22.5 MB | −1.1% | ok |

### Payload index (`cache-scan`, 65,536 objects, Linux)

| Metric (µs unless stated) | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| `upsert_many`, 512 objects per batch, p50 / p99 | 4,373 / 9,551 | 6,876 / 11,773 | +57.2% / +23.3% | ok (limits 112% / 87%) |
| dirty-replay page (1,024 entries) p50 | 261 | 383 | +46.7% | ok (limit 76%) |
| eviction scan page (1,024 rows) p50 / p99 | 452 / 665 | 709 / 818 | +56.9% / +23.0% | ok (limits 78% / 64%) |
| `mark_uploading`+`mark_uploaded` (durable) p50 | 4,257 | 3,033 | −28.8% | ok |
| restart (`CacheIndex::open`) p50 | 3,939 | 2,726 | −30.8% | ok |
| closed file | 10,948,608 B | 8,916,992 B | −18.6% | improved |
| peak RSS | 19.9 MB | 19.9 MB | 0% | ok |

### SFS-733/SFS-737 churn workload (1,024 files per cycle, compaction on, Linux)

| Metric | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| fresh database (`initial`) | 1,056,768 B | 143,360 B | −86.4% | improved |
| per-file churn time, cycles 0–3 | 877 / 837 / 851 / 827 µs | 927 / 814 / 825 / 821 µs | +5.7% / −2.7% / −3.0% / −0.6% | ok |
| file at cycles 1–3 | 4,214,784 / 8,425,472 / 8,425,472 B | 4,460,544 / 8,916,992 / 8,916,992 B | +5.8% | ok |
| fragmented bytes, cycles 1–3 | 567,159 / 2,955,235 / 1,138,637 | 837,495 / 3,450,851 / 1,624,013 | +47.7% / +16.8% / +42.6% | cycles 1 and 3: candidate → accepted, as on macOS and Windows |
| Balanced compaction duration | 153 ms | 114 ms | −25.7% | ok |
| file and fragmented bytes after compaction | 7,110,656 / 261,245 B | identical | 0% | ok |
| file after 2,000 `set_attr` writes and close | 14,209,024 B | identical | 0% | ok |
| dirty reopen | 6.3 ms | 5.2 ms | −17.8% | ok |
| `set_attr` p50 / p95 / p99 | 31.8 / 41.8 / 77.5 µs | 24.8 / 35.0 / 66.4 µs | −21.9% / −16.3% / −14.3% | ok |
| process wall time | 3.72 s | 3.79 s | +2.0% | ok |

The median file sizes match the macOS and Windows runs byte for byte,
including the compaction results. The fragmented-bytes candidate is the same
as item 1 under macOS: redb 5 reports more free pages inside the same
physical file for the same stored data, physical size stays within the
limit, and compaction ends at the same size. In one redb5 trial the churn
file reached 6,688,768 B at cycle 1 and 13,373,440 B at cycle 3 (the medians
are unaffected). Compaction still ended at 7,110,656 B.

No local timing is slower in every trial. The rows with medians more than
10% worse (relaxed and durable commit, rename, Balanced compaction, restart,
and the payload-index scans) all have overlapping ranges.

### Balanced vs Maximum compaction (redb 5 only, Linux)

| | Balanced | Maximum |
|---|---|---|
| passes | 1 | 1 |
| duration | 50.3 ms [23.0–80.7] | 57.7 ms [25.8–112] |
| file after compaction | 2,564,096 B | 2,494,464 B |
| reclaimed (median) | 1,716,224 B | 1,785,856 B (+4.1%) |
| file after 2,000 later inserts | 5,124,096 B | 4,984,832 B (−2.7%) |
| later insert p50 / p99 | 61.9 / 145 µs | 60.2 / 133 µs |

Maximum again reclaims less than 10% more, so the Balanced decision stands.

### Mounted FUSE latency (SFS-1145, Linux)

Same host, 2026-12-01. `studiofs bench <mount> --report <file>` ran against
the published v0.2.5 Linux binary (SHA-256
`5d9e521dd9aab7488d5307bf56fab73b86a2bdc52c400407c5b1d1f10b027e68`) and the
0.2.6 candidate built from a clean `5c6bdd04` (`studiofs 0.2.6-dev.10`,
SHA-256 `9a52e4e6294978555a731f77c41100e3bdefe29c7c788dea51ce423f110e1c1a`).
Each trial used a new volume in a local Compose RustFS and PostgreSQL
(disposable schema), a fresh client root and a fresh `--cache-dir` on ext4,
then `init`, `mount`, `bench`, `umount` and `destroy` with the binary under
test. Two rounds alternated 0.2.5, 0.2.6 / 0.2.6, 0.2.5 / 0.2.5, 0.2.6. All
twelve runs and `destroy` calls exited 0. Each bench wrote 1,000 small files,
80 medium files and one 4.2 GB file, and took 62–81 s. Reports:
`target/sfs-1145/upgrade/{bench,bench2}/<version>-<trial>/bench.json`.

Medians of six trials, with the p99 ranges:

| Phase (ms) | 0.2.5 p50 / p95 / p99 | 0.2.6 p50 / p95 / p99 | Δ p95 / p99 | 0.2.5 p99 range | 0.2.6 p99 range |
|---|---|---|---|---|---|
| stat (1,000 files) | 0.115 / 0.198 / 0.299 | 0.113 / 0.197 / 0.277 | 0% / −7% | 0.207–0.397 | 0.183–0.368 |
| small-file write (1,000) | 10.2 / 39.0 / 55.6 | 5.65 / 38.3 / 58.2 | −2% / +5% | 52.2–57.5 | 49.3–76.2 |
| medium-file write (80) | 18.8 / 44.3 / 53.0 | 14.3 / 45.1 / 62.4 | +2% / +18% | 45.6–81.2 | 48.8–67.5 |
| read during upload (1,081) | 3.24 / 7.11 / 8.51 | 3.23 / 7.04 / 8.50 | −1% / 0% | 8.08–8.61 | 8.22–11.9 |
| first read (1,081) | 3.58 / 8.95 / 10.8 | 3.26 / 8.08 / 9.85 | −10% / −9% | 9.64–25.9 | 9.30–11.7 |
| hot read (1,081) | 2.99 / 5.68 / 7.30 | 3.07 / 5.60 / 6.63 | −1% / −9% | 6.01–8.49 | 5.55–7.20 |
| pseudo-random read (1,081) | 3.19 / 5.64 / 7.22 | 3.05 / 5.35 / 6.53 | −5% / −10% | 6.18–9.06 | 5.44–7.28 |
| sequential medium read (80) | 4.78 / 6.25 / 6.78 | 4.71 / 5.54 / 5.80 | −11% / −14% | 6.01–8.58 | 5.52–8.40 |

All ranges overlap. The `stat` tail that was slower in every Windows trial is
not slower here. In the first round alone, 0.2.6 write p99 was higher in
every trial, but the second round did not reproduce it (see the
[SFS-1145 test record](../tests.md#sfs-1145-linuxfuse-release-verification-for-redb-5)).

After each bench, the payload index (`index/cache.redb`) measured
131,072–303,104 B (median 229,376 B) for 0.2.5 and 200,704–393,216 B (median
225,280 B) for 0.2.6, with overlapping ranges. `destroy` removes the metadata
redb, so it was not measured after the bench.

No unexplained regression above the declared limits remains on Linux.

## macOS rerun with the release candidate (SFS-1146, 2026-12-01)

SFS-1146 ran the four commands under "Reproduce" again on the macOS host of
the first results section, with `python3` and `--trials 6`. The redb5 side
is now the release candidate. Compare these numbers only with the earlier
macOS results above, not with Windows or Linux.

### Host and build identity

- Host: the same Apple M5 (arm64), 16 GiB RAM, macOS 27.2.1 (26B131), on AC
  power with low-power mode off. The repository and `target/` are on the same
  external USB APFS volume. The probes ran warm, with nothing else running.
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25), `--release --locked`.
- redb44 side: source `d5c0660f` plus the copied probe files; redb 4.4.0.
  `studiofs-meta` `96d4428e7b3197ee576ad60561a30b08f0208c151d6afc0f370dbb71ff48f030`
  (the `meta-ops` probe changed after the first run, see "Probe race" above),
  `studiofs-cache` `563a4d043abd410911e57f43669a075128e382a14b7fa293fc1f021a3c9af42b`.
- redb5 side: source `386e8e6c`, clean, the same product sources as the
  `ddc0f40a` release candidate; redb 5.0.0. `studiofs-meta`
  `e866e5458d5f18d0bdf12a81e6d88262b0ec1c9e629f325cf3163662ce635274`,
  `studiofs-cache` `4fe712641fe2dbf2abe5762515a6df663e82988fd439ad6db269dba50545657d`.
- Six alternating trials, 42 probe processes, all passed with no busy-skip
  reruns. Copies of `summary.md`, `summary.json`, `process-stats.json` and
  `build-identity.json` are in `target/sfs-1146/ab/`.

### Local metadata and payload index (macOS rerun)

| Metric (µs unless stated) | redb 4.4.0 | redb 5.0.0 | Δ | Verdict |
|---|---|---|---|---|
| create_file p50 / p95 / p99 | 43.0 / 47.3 / 56.6 | 41.0 / 47.6 / 65.9 | −4.8% / +0.7% / +16.3% | ok |
| lookup+getattr p50 | 2.38 [2.38–2.42] | 2.04 [2.04–2.21] | −14.3% | improved |
| relaxed commit (`set_attr`) p50 / p99 | 25.1 / 52.6 | 24.1 / 44.0 | −4.0% / −16.4% | ok |
| durable commit (`set_attr` + barrier) p50 / p99 | 5,807 / 8,052 | 5,752 / 8,767 | −0.9% / +8.9% | ok |
| replica import, 512 events per batch, p50 | 3,524 | 3,308 | −6.1% | ok |
| journal replay, 1,024-event page, p50 | 75.9 | 67.9 | −10.5% | ok |
| Balanced compaction | 155 ms | 153 ms | −0.8% | ok |
| restart (`RedbMetaEngine::open`) p50 | 4,318 | 4,700 | +8.8% | ok |
| file before compaction / fragmented | 8,425,472 / 4,392,954 B | 6,688,768 / 2,656,250 B | −20.6% / −39.5% | improved |
| file after compaction / after inserts / closed | 3,919,872 / 7,835,648 / 7,835,648 B | identical | 0% | ok |
| payload index `upsert_many` p50 / p99 | 5,908 / 9,410 | 5,806 / 8,732 | −1.7% / −7.2% | ok |
| payload index `mark_uploading`+`mark_uploaded` p50 / p95 | 6,070 [5,918–6,177] / 7,109 | 6,642 [6,484–6,829] / 7,755 | +9.4% / +9.1% | ok (limits 10% / 15%) |
| payload index restart p50 | 4,585 | 4,678 | +2.0% | ok |
| payload index closed file | 10,948,608 B | 8,916,992 B | −18.6% | improved |

`mark_uploading`+`mark_uploaded` is again slower in every trial (redb5 min
6,484 µs > redb44 max 6,177 µs), now by +9.4% at p50 and +9.1% at p95. Both
stay under their limits. The first macOS run measured +7.8%. The step is two
durable commits dominated by `F_FULLFSYNC`, so it stays a delta to watch,
not a regression.

### SFS-733/SFS-737 churn workload (macOS rerun)

| Metric | redb 4.4.0 | redb 5.0.0 | Δ | First macOS run (redb 5) |
|---|---|---|---|---|
| fresh database (`initial`) | 1,056,768 B | 143,360 B | −86.4% | 143,360 B |
| per-file churn time, cycles 0–3 | 525 / 525 / 518 / 533 µs | 498 / 488 / 496 / 495 µs | −4% to −7% | 493 / 471 / 490 / 476 µs |
| file at cycles 0–3 | 2,109,440 / 4,214,784 / 8,425,472 / 8,425,472 B | 2,232,320 / 4,460,544 / 8,916,992 / 8,916,992 B | +5.8% | 8,916,992 B at cycle 3 |
| fragmented bytes, cycles 0 / 2 / 3 | 339,500 / 3,051,491 / 1,179,597 | 462,380 / 3,538,915 / 1,785,805 | +36% / +16% / +51% | candidate → accepted, as before |
| Balanced compaction duration | 160 ms [87–191] | 170 ms [156–192] | +6.4% | 189 ms |
| file and fragmented bytes after compaction | 7,110,656 / 261,245 B | 7,110,656 / 261,245 B (3 of 6 trials) | 0% | same values (1 of 6 trials) |
| file after 2,000 `set_attr` writes and close / after dirty reopen | 14,209,024 B | identical | 0% | 14,209,024 B |
| dirty reopen | 6.4 ms | 6.9 ms | +9.0% | 6.1 ms |
| lookup+getattr p50 | 2.7 µs | 2.5 µs | −7.4% | 2.6 µs |
| `set_attr` p50 / p95 / p99 | 20.1 / 25.5 / 34.0 µs | 20.5 / 25.8 / 32.1 µs | +2.2% / +1.0% / −5.7% | 21.4 / 29.5 / 33.7 µs |
| process wall time | 2.46 s | 2.34 s | −5.1% | — |

Every size matches the first macOS run byte for byte. The fragmented-bytes
candidate is the same accepted item 1 under "Candidate regressions". The
`set_attr` p95 candidate of the first run did not come back (+1.0%). Page
statistics are missing in some redb 5 trials after compaction (3 of 6) and
at cycle 1 (1 of 6). That is the known best-effort `try_lock` timing of
item 3, now also hitting one cycle checkpoint. The values that are present
match. Balanced vs Maximum compaction gave the same bytes as before (1,716,224
against 1,785,856 B reclaimed, +4.1%), so the Balanced decision stands.

No unexplained regression above the declared limits remains on macOS.

### Mounted macFUSE latency (SFS-1146, macOS)

Same host, 2026-12-01, macFUSE 5.5.0 with the default legacy backend.
`studiofs bench <mount> --report <file>` ran against the published v0.2.5
macOS binary (SHA-256
`ce0cf7162ac776242e63eaf6c5599257b226d37d7890384edb94e292aad3fbd9`) and the
0.2.6 candidate built from a clean `ddc0f40a` (`studiofs 0.2.6-dev.12`,
SHA-256 `a38b2e1689abb3bdeb38c256724f0713922130b22e8ac14d58cf4ff45c8fd3a1`).
Each trial used a new volume in a local Compose RustFS and PostgreSQL
(disposable schema; Docker runs in the OrbStack VM), a fresh client root and
a fresh `--cache-dir` on the external APFS volume, then `init`, `mount`,
`bench`, `umount` and `destroy` with the binary under test. Two rounds
alternated 0.2.5, 0.2.6 / 0.2.6, 0.2.5 / 0.2.5, 0.2.6. All twelve runs and
`destroy` calls exited 0. Each bench wrote 1,000 small files, 80 medium files
and one 4.2 GB file, and took 91–142 s. Reports:
`target/sfs-1146/upgrade/{bench,bench2}/<version>-<trial>/bench.json`.

Medians of six trials, with the p99 ranges:

| Phase (ms) | 0.2.5 p50 / p95 / p99 | 0.2.6 p50 / p95 / p99 | Δ p95 / p99 | 0.2.5 p99 range | 0.2.6 p99 range |
|---|---|---|---|---|---|
| stat (1,000 files) | 0.0559 / 0.0651 / 0.0777 | 0.0554 / 0.0666 / 0.0792 | +2% / +2% | 0.0688–0.0871 | 0.0700–0.107 |
| small-file write (1,000) | 38.3 / 143 / 207 | 37.8 / 146 / 214 | +2% / +3% | 109–220 | 199–226 |
| medium-file write (80) | 41.8 / 139 / 196 | 44.2 / 137 / 184 | −1% / −6% | 74.3–249 | 137–200 |
| read during upload (1,081) | 3.71 / 13.0 / 16.0 | 3.67 / 12.9 / 15.7 | −1% / −2% | 15.7–16.1 | 15.6–16.3 |
| first read (1,081) | 3.13 / 3.82 / 4.22 | 3.11 / 3.81 / 4.35 | 0% / +3% | 3.91–6.88 | 4.01–15.3 |
| hot read (1,081) | 3.18 / 8.43 / 9.76 | 3.14 / 3.85 / 4.37 | −54% / −55% | 3.91–16.0 | 3.88–15.8 |
| pseudo-random read (1,081) | 3.18 / 3.93 / 4.74 | 3.18 / 3.81 / 4.10 | −3% / −13% | 4.13–15.3 | 3.93–16.2 |
| sequential medium read (80) | 3.81 / 4.06 / 4.14 | 3.77 / 4.14 / 4.26 | +2% / +3% | 3.97–4.66 | 4.05–5.01 |

All p99 ranges overlap. The read tails are bimodal on this host: a trial's
read p99 is either near 4 ms or near 16 ms, for both binaries. The hot-read
median moved only because three 0.2.5 trials and one 0.2.6 trial fell into
the slow mode, so it is not an improvement claim. The small-file write p99
of 0.2.5 had one low trial (109 ms); without it, both binaries range from
192 to 226 ms.

After each bench, the payload index (`index/cache.redb`) measured
221,184–602,112 B (median 342,016 B) for 0.2.5 and 151,552–442,368 B (median
202,752 B) for 0.2.6, with overlapping ranges. `destroy` removes the metadata
redb, so it was not measured after the bench.

No unexplained regression above the declared limits remains on macOS.
