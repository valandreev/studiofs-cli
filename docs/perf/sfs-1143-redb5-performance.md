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

On Windows, use `py -3` in place of `python3`. Peak RSS is recorded only on
Unix hosts (`os.wait4`). The script writes `build-identity.json`,
`process-stats.json`, `logs/`, `summary.json` and `summary.md` under
`target/sfs-1143/`. Remove the baseline worktree afterwards with
`git worktree remove --force target/sfs-1143/baseline-src`.

## Results

Pending.
