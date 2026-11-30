# SFS-1137: Freeze the 0.2.5 redb baseline and capture migration acceptance inputs

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It is maintained in accordance with `.agent/PLANS.md` at the repository root.

## Purpose / Big Picture

StudioFS 0.2.6 will move its local metadata and payload-index storage from redb 4.4.0 to redb 5.x (Linear SFS-1138). redb is the embedded key-value database ("a single `.redb` file with typed tables") that holds every mounted client's local metadata view and payload cache index. A maintenance release must prove that an existing 0.2.5 client upgrades safely, not merely that redb 5 can create fresh databases. This plan freezes everything the upgrade will be compared against: the exact 0.2.5 source and binary, the resolved redb version, the redb tables StudioFS persists, the pinned 0.2.5 fixture files and their checksums, the tests that currently pass on them, and a Windows performance reference captured before any dependency changes.

After this work, someone implementing SFS-1138 can rerun the commands below on the redb 5 branch, compare every number and test result to the values recorded here, and run upgrade and rollback checks on separately named disposable copies without ever touching the sealed fixtures. No dependency, persisted format, shared metadata identity, or release tag changes in this plan.

## Progress

- [x] (2026-11-30 09:45Z) Recorded repository root, branch `feature/sfs-1137-01-freeze-the-025-redb-baseline-and-capture` (from `main` at `874fa9ac47bc6ff915a2fa02ba8ca37d2706e711`, "chore: bump version to 0.2.6"), clean `git status`. Read the root `AGENTS.md`, the scoped `crates/studiofs-meta/AGENTS.md` and `crates/studiofs-cache/AGENTS.md`, `.agent/PLANS.md`, and Linear SFS-1137 with relations (no comments existed).
- [x] (2026-11-30 09:50Z) Verified the sealed release identity: tag `v0.2.5` → `c2ec4fed7b400b7e52e5634e4c1ba116f50db196`; downloaded the published Windows x86_64 assets and checked their SHA-256 values; read the published `BUILD-INFO.json`.
- [x] (2026-11-30 09:55Z) Built the 0.2.5 binary from the tag in a detached worktree under `target/` with the release toolchain (rustc 1.95.0) and recorded its hash.
- [x] (2026-11-30 09:55Z) Recorded redb 4.4.0 as the version resolved by the v0.2.5 `Cargo.lock`, and redb 5.0.0 as the upstream target with crates.io and GitHub provenance and the on-disk implications from its changelog.
- [x] (2026-11-30 10:00Z) Inventoried every direct redb consumer and persisted table definition in `studiofs-meta` and `studiofs-cache`.
- [x] (2026-11-30 10:05Z) Ran the manifest checksum test and the baseline fixture, redb 4.x compatibility, and payload-index baseline tests; all executed a nonzero number of tests and passed.
- [x] (2026-11-30 10:20Z) Added three small ignored measurement probes (no production code), ran each three times in release mode, and recorded the Windows reference numbers.
- [x] (2026-11-30 10:25Z) Created named disposable upgrade/rollback copies under `target/sfs-1137/disposable/` and re-verified that the sealed fixtures still hash to the manifest values after every run.
- [x] (2026-11-30 10:30Z) Ran `cargo fmt --all -- --check` and `cargo clippy --locked -p studiofs-meta -p studiofs-cache --all-targets -- -D warnings`; both clean.
- [ ] SFS-1138: rerun the "Before/after test matrix" and "Windows reference run" sections on the redb 5.x branch and append the after-column results here or in the SFS-1138 plan.

## Surprises & Discoveries

- Observation: A release build from the tag is not byte-identical to the published release binary, even with the same toolchain and `--locked` lock file.
  Evidence: published `studiofs.exe` SHA-256 `3209db3985bf0a83ea3c87920e9a873bf3419aa3d3da3d7c75dbcaf6146eb74c` (64,195,072 bytes) versus local build `e057301f10236c90ad67ac7b8833de19ce30c851e6492190072960ad380d31fd` (64,197,632 bytes). The Rust build embeds absolute source paths, and the local checkout path differs from the release runner's. The published artifact is therefore the canonical "real baseline binary"; the local build is a convenience copy of the same source.

- Observation: With redb 4.4.0 the first writes after compaction roughly double the compacted file, independent of reopen.
  Evidence: in the first run set (latency writes before compaction, superseded) the compacted 7,262,208-byte file stayed at 7,282,688 bytes on close and grew to 14,561,280 bytes on `RedbMetaEngine::open`. In the final run set (2,000 `set_attr` writes after compaction, see Revision note) the compacted 7,110,656-byte file grows to 14,209,024 bytes during those writes and the following reopen does not grow it further, in all three runs. So the growth is redb region allocation on the first write transaction after compaction (an open performs one), not something reopen-specific. This is a baseline to compare, not a defect claim; redb 4.6.0 states that "a new database starts at 72 KiB instead of about 1 MiB, and grows as it is written to", so fresh-file and growth sizes are expected to change under redb 5. The redb-internal cause was not investigated further; SFS-1138 should record whether redb 5 keeps, removes or changes this post-compaction growth before calling any size difference a regression.

- Observation: The churn workload now writes more local event rows than when SFS-737 recorded it, so its compaction result differs from that report although the pre-compaction size is unchanged.
  Evidence: at checkpoint `cycle-0003` the event log has 106,518 rows (SFS-737 recorded 77,842) and the physical file is 8,425,472 bytes in both (median); compaction now ends at 7,110,656 bytes (SFS-737: 4,255,744 bytes). Compare SFS-1138 against the numbers in this plan, not against SFS-737.

- Observation: The pinned 0.2.5 fixtures were sealed at `81298aea9726a8c3b2d1e752c72de00ce5fa75be`, an ancestor of `v0.2.5`, and neither they nor the redb table layout or payload index source changed between `v0.2.5` and the current `main`.
  Evidence: `git merge-base --is-ancestor 81298aea v0.2.5` succeeds; `git diff --stat v0.2.5 HEAD` over the four fixture directories, `crates/studiofs-meta/src/redb_engine/layout.rs` and `crates/studiofs-cache/src/payload_index.rs` is empty; the only `Cargo.lock` change is the workspace version bump, and redb stays 4.4.0. The current `main` is therefore a valid stand-in for 0.2.5 when measuring redb behavior.

- Observation: None of StudioFS's persisted redb tables uses the `Option<&str>`, `Option<String>`, `Option<bool>` or `Option<char>` key/value types whose encoding redb 5.0 changed, and neither crate implements redb's `Value` or `Key` trait for its own types.
  Evidence: every table definition in the inventory below uses only `u8`, `u64`, `i64`, `u128`, `&str` and `&[u8]`; a search for `impl Value for`, `impl Key for`, `impl redb::Value` and `impl redb::Key` in both crates returns nothing. StudioFS encodes its records into `&[u8]` itself, so redb 5's silent-misread warning for custom `Value` implementations does not apply.

## Decision Log

- Decision: Treat the published release asset as the canonical 0.2.5 binary identity and record the local tag build separately.
  Rationale: The published `BUILD-INFO.json` ties the binary hash to the source commit, toolchain and `Cargo.lock` hash. The local build cannot reproduce the hash because of embedded paths (see Surprises), but it proves the tag still builds with `--locked` on the release toolchain.
  Date/Author: 2026-11-30, Claude (SFS-1137 implementer).

- Decision: Run the Windows reference workload from the current `main` (`874fa9ac`), not from the tag worktree.
  Rationale: The measurement probes are new test code, so they cannot exist on the immutable tag. redb, its lock entry, the table layout and the fixtures are byte-identical between the tag and `main` (see Surprises), so the redb behavior measured is the 0.2.5 behavior. The same probes on the SFS-1138 branch give the after-column.
  Date/Author: 2026-11-30, Claude.

- Decision: Fill the missing metrics with three small, ignored, report-only probes instead of new tooling: timing lines added to the existing SFS-733 churn workload, one fixture reopen probe in `crates/studiofs-meta/src/baseline_fixtures.rs`, and one payload-index accounting probe in `crates/studiofs-cache/src/payload_index.rs`.
  Rationale: The existing churn workload already covered churn, file size and compaction, but not read/write latency, reopen or cache accounting. Each probe reuses the existing test helpers and asserts only correctness (namespace, accounting counters, survivors). It reports timings and never asserts them, because timings are host-specific.
  Date/Author: 2026-11-30, Claude.

- Decision: Use the redb 4.x `Database::compact()` loop as the "Balanced compaction" baseline.
  Rationale: The redb 5.0.0 changelog says `compact()` now takes a `CompactionMode` and that `compact(CompactionMode::Balanced)` "compact[s] as before". The 4.x call is therefore the Balanced baseline; `CompactionMode::Maximum` is new in 5.0 and has no 4.x counterpart.
  Date/Author: 2026-11-30, Claude.

- Decision: Define the upgrade/rollback copies as plain file copies under `target/sfs-1137/disposable/` with `.redb5-upgrade.redb` and `.redb4-rollback.redb` suffixes, created by a documented command rather than checked in.
  Rationale: The sealed fixtures must never be opened for writing. The existing tests already copy them to `target/` temp directories (`copy_to_temp` in `baseline_fixtures.rs`); the named copies give SFS-1138 a stable place for manual upgrade and rollback probes with the 0.2.5 binary, and can be recreated at any time.
  Date/Author: 2026-11-30, Claude.

## Outcomes & Retrospective

The 0.2.5 redb baseline is frozen. The tag, published binary, local rebuild, `Cargo.lock` and redb 4.4.0 lock entry are identified by hash. The upstream target, redb 5.0.0, is the latest release on crates.io as of 2026-11-30; no 5.x patch release exists yet. All 40 entries in the sealed fixture manifest match their SHA-256 values before and after every run, and the redb-backed fixtures are copied to named disposable files for SFS-1138. Twenty-seven distinct focused baseline tests ran and passed, 38 executions in all: the 11 default-feature `baseline_fixtures` tests also ran again inside the 13 `test-successor` ones (see Concrete Steps for each count). The Windows reference run is captured with three repetitions per probe. Gaps that remain are listed in the test matrix: PostgreSQL/S3-backed tests, native Linux/macOS mounts, mounted WinFSP E2E, a sealed metadata fixture that carries upload-ledger rows, and any mixed-version (redb 4 and 5 processes on one file) test. The redb 5 after-column is SFS-1138's job.

## Context and Orientation

StudioFS is a Rust 2024 workspace (root `Cargo.toml`) for a local-first filesystem over S3-compatible object storage, with PostgreSQL holding shared metadata. Each mounted client serves file system calls from a local redb database, so redb's on-disk compatibility decides whether an existing client can start after an upgrade, and whether it can go back to the old binary afterwards ("rollback").

Two crates use redb directly; both take it from the workspace dependency `redb = "4.3"` in the root `Cargo.toml` (line 53), which `Cargo.lock` resolves to 4.4.0.

`crates/studiofs-meta` owns the local metadata engine `RedbMetaEngine` (`crates/studiofs-meta/src/redb_engine.rs` and the `redb_engine/` directory). All of its persisted tables are declared in `crates/studiofs-meta/src/redb_engine/layout.rs`, except `local_logical_usage` in `redb_engine/logical_usage.rs`. Snapshot artifacts (read-only metadata snapshots used by snapshot mounts) are separate redb files with the same tables, opened through `RedbMetaEngine::open_read_only`. Files that import redb types: `src/lib.rs`, `src/baseline_fixtures.rs` (tests), `src/pg_engine/local_state.rs`, `src/redb_engine.rs`, and `src/redb_engine/{chunk_state,format,fs_ops,gc,inodes,logical_usage,namespace_merge,payload_objects,replication,retained,scratch,snapshots,txn,xattr}.rs`, plus the tests `src/pg_engine/tests/{lifecycle,replication_backlog}.rs` and `src/redb_engine/tests/{format,local_storage_churn,txn}.rs`. redb APIs in production use: `Database::create`, `Database::open`, `ReadOnlyDatabase::open` (`redb_engine.rs` lines 1138–1157 and 1299, `redb_engine/format.rs` line 324), `Durability::{Immediate, None}` with `set_durability` (`redb_engine.rs` lines 506–551), `Database::compact()` (`redb_engine/gc.rs` line 440), `TableError::TableDoesNotExist` handling (`format.rs`, `scratch.rs`, `snapshots.rs`), and `ReadableTableMetadata`.

`crates/studiofs-cache` owns the payload index `CacheIndex` (`crates/studiofs-cache/src/payload_index.rs`, compiled as the module `runtime::cache_index`). It tracks which payload objects are cached locally, dirty, uploading or evictable, and keeps byte accounting counters. It uses `ReadOnlyDatabase::open` (line 273), `Database::create` (line 295), `Database::open` (line 302) and, in tests, `Database::compact()` (line 2313).

The test-only custom `StorageBackend` is `RemoveFaultBackend` in `crates/studiofs-meta/src/redb_engine/tests/txn.rs` (line 94). It injects I/O faults into redb and is affected by redb 5's change of `StorageBackend` I/O methods to return `BackendError`.

The sealed 0.2.5 fixtures live in `crates/studiofs-meta/tests/fixtures/baseline-0.2.5/` and are listed, with fixtures in other crates, in `baseline-0.2.5/manifest.json`. The test `crates/studiofs-meta/tests/baseline_fixture_manifest.rs` fails if any listed file's SHA-256 drifts or an unlisted file appears. `crates/studiofs-meta/tests/fixtures/README.md` explains how they were captured and forbids casual regeneration. `crates/studiofs-meta/src/baseline_fixtures.rs` holds the decode, open and upgrade tests; its `copy_to_temp` helper copies a fixture into a `target/` temp directory before opening it, so tests never write to the sealed file. The older redb 4.1 and 4.3 compatibility fixtures (`redb-4.1-metadata.redb`, `redb-4.3-metadata.redb` and their cache-index counterparts) are covered by separate tests.

### Persisted redb table inventory

Each line is: table name, key type → value type, Rust constant, file. "Base" tables hold peer-visible state replayed from PostgreSQL; unprefixed tables are the local overlay; "tombstone" tables mark local deletions of base rows.

`crates/studiofs-meta/src/redb_engine/layout.rs` (local metadata, snapshot artifacts):

    settings                        &str  -> &[u8]  SETTINGS_TABLE (format info, volume settings, local revision)
    ignore_rules_cache              u8    -> &[u8]  IGNORE_RULES_CACHE
    scratch_inodes                  u64   -> &[u8]  SCRATCH_INODES        (scratch state: local-only files)
    scratch_dentries                &[u8] -> u64    SCRATCH_DENTRIES
    scratch_overlay                 &[u8] -> &[u8]  SCRATCH_OVERLAY
    scratch_xattrs                  &[u8] -> &[u8]  SCRATCH_XATTRS
    scratch_symlinks                u64   -> &[u8]  SCRATCH_SYMLINKS
    scratch_conflicts               u64   -> &[u8]  SCRATCH_CONFLICTS
    scratch_orphans                 &[u8] -> &[u8]  SCRATCH_ORPHANS
    counters                        &str  -> u64    COUNTERS_TABLE        (replay cursor, event seq, prune floor)
    local_allocator_state           &str  -> &[u8]  LOCAL_ALLOCATOR_STATE_TABLE
    inodes / base_inodes            u64   -> &[u8]  INODES_TABLE / BASE_INODES_TABLE
    inode_lifecycle                 u64   -> &[u8]  INODE_LIFECYCLE_TABLE
    pending_regular_file_recovery   u64   -> &[u8]  PENDING_REGULAR_FILE_RECOVERY_TABLE
    inode_tombstones                u64   -> u8     INODE_TOMBSTONES_TABLE
    dentries / base_dentries        &[u8] -> &[u8]  DENTRIES_TABLE / BASE_DENTRIES_TABLE
    dentries_by_inode / base_…      &[u8] -> u8     DENTRIES_BY_INODE_TABLE / BASE_DENTRIES_BY_INODE_TABLE
    dentries_by_folded_name / base_… &[u8] -> u8    DENTRIES_BY_FOLDED_NAME_TABLE / BASE_DENTRIES_BY_FOLDED_NAME_TABLE
    directory_aliases               u64   -> u64    DIRECTORY_ALIASES_TABLE
    dentry_tombstones               &[u8] -> u8     DENTRY_TOMBSTONES_TABLE
    local_dentry_mutations          &[u8] -> u8     LOCAL_DENTRY_MUTATIONS_TABLE
    regular_file_overlay            &[u8] -> &[u8]  REGULAR_FILE_OVERLAY_TABLE (chunk/slice state)
    regular_file_base               &[u8] -> &[u8]  REGULAR_FILE_BASE_TABLE
    pending_regular_file_compaction &[u8] -> u8     PENDING_REGULAR_FILE_COMPACTION_TABLE
    pending_deletions               u64   -> i64    PENDING_DELETIONS_TABLE
    pending_creates                 u64   -> &[u8]  PENDING_CREATES_TABLE
    deferred_deletes                u64   -> &[u8]  DEFERRED_DELETES_TABLE
    undo_log                        u64   -> &[u8]  UNDO_LOG_TABLE
    symlinks / base_symlinks        u64   -> &[u8]  SYMLINKS_TABLE / BASE_SYMLINKS_TABLE
    symlink_tombstones              u64   -> u8     SYMLINK_TOMBSTONES_TABLE
    xattrs / base_xattrs            &[u8] -> &[u8]  XATTRS_TABLE / BASE_XATTRS_TABLE
    xattr_tombstones                &[u8] -> u8     XATTR_TOMBSTONES_TABLE
    acl_rules / base_acl_rules      &[u8] -> u8     ACL_RULES_TABLE / BASE_ACL_RULES_TABLE
    acl_rule_tombstones             &[u8] -> u8     ACL_RULE_TOMBSTONES_TABLE
    event_log                       u64   -> &[u8]  EVENT_LOG_TABLE (local dirty journal: unpublished events)
    local_upload_ledger             &[u8] -> &[u8]  LOCAL_UPLOAD_LEDGER_TABLE (upload begin/confirm ledger)

`crates/studiofs-meta/src/redb_engine/logical_usage.rs`:

    local_logical_usage             u64   -> u128   LOGICAL_USAGE

`crates/studiofs-cache/src/payload_index.rs` lines 33–36 (payload index):

    payload_objects                 u64   -> &[u8]  PAYLOAD_OBJECTS_TABLE
    dirty_order                     u64   -> u64    DIRTY_ORDER_TABLE
    access_order                    u64   -> u64    ACCESS_ORDER_TABLE
    counters                        &str  -> u64    COUNTERS_TABLE (byte accounting)

Test-only tables, never in a user's file: `sfs732_churn` (`u64 -> &[u8]`, `redb_engine/tests.rs` line 1492) and the fault-injection tables in `redb_engine/tests/txn.rs`. No `MultimapTableDefinition` exists in either crate. Tests in `pg_engine/tests/` re-declare `event_log`, `dentries`, `inode_lifecycle` and `base_inodes` inline with the same types to inspect them.

### redb versions and upstream provenance

The v0.2.5 `Cargo.lock` resolves `redb 4.4.0` from crates.io with checksum `39178e0a867f9e3eaa6292a4ab1dd3613f2519c5b564341e1e7b29b270736cc4`; the current `main` is unchanged. The upstream target is redb 5.0.0, published to crates.io on 2026-11-18 (checksum `11175cc688ba1b9d3cec4fe582fd82cb97e2a82e28ccc8101b7b8030a8003280`, `rust-version` 1.90), tagged `v5.0.0` at commit `0d53424a7e0a38b2665e4d41f40bb6372da953ad` in `cberner/redb`, release page https://github.com/cberner/redb/releases/tag/v5.0.0. Between them are 4.5.0 (2026-11-05) and 4.6.0 (2026-11-13). No 5.x patch release exists as of 2026-11-30, so 5.0.0 is the latest reviewed 5.x version. The reviewed changelog is `CHANGELOG.md` at tag `v5.0.0` (https://raw.githubusercontent.com/cberner/redb/v5.0.0/CHANGELOG.md, SHA-256 `7b0a286795c0174eff27ee81f8f3638650cf29fa0f6defaff1b20bc79846ba66`).

The upstream statements that matter for persisted data, in plain words:

The 5.0.0 changelog does not announce a file-format version change. It changes the encoding of `Option<&str>`, `Option<String>`, `Option<bool>` and `Option<char>`; old tables with those types fail to open with `TableTypeMismatch`, and custom `Value` implementations that embed them are misread silently. StudioFS uses none of these (see Surprises).

File locking now uses only byte-range locks. On Linux, redb 4.2 or earlier must not open a file that a redb 5.x process has open. A read-only open by redb 5 fails with `DatabaseError::LockProtocolMismatch` if a redb 4.3 or 4.4 read-only handle has the file open. 0.2.5 uses 4.4.0, so a mixed-version upgrade (an old and a new process touching the same file at once) must be refused rather than tolerated; rollback after a clean shutdown is the supported path to prove.

`Database::compact()` now takes a `CompactionMode`; `Balanced` matches the old behavior and `Maximum` is new. `StorageBackend` I/O methods return `BackendError` (affects `RemoveFaultBackend`). `TableTypeMismatch`/`TypeDefinitionChanged` errors are boxed. `ReadableDatabase` is sealed. Range iterators now borrow their table. API-only breaks SFS-1138 will also meet, none of which change stored bytes: `extract_if`/`range` take a `KeyRange`, the inherent `ReadOnlyTable::get`/`range` methods are removed, the `chrono_v0_4` feature is removed, and a new default `std` feature exists (only relevant with `default-features = false`; the workspace uses defaults). 4.6.0 starts new databases at 72 KiB instead of about 1 MiB, and 4.6.0 fixes repair falling back to a commit slot that failed its checksum. Both change observable file sizes and recovery behavior relative to this baseline.

## Plan of Work

The work is evidence only. It changes no production code and no dependency. It adds three ignored, report-only test probes and documents their output in `docs/perf/local-redb-growth-workload.md`.

In `crates/studiofs-meta/src/redb_engine/tests/local_storage_churn.rs`, the existing ignored test `local_metadata_churn_redb_growth_workload` now opens its own database path, instead of the `temp_engine()` helper that hides the path, so it can reopen the file. It prints `SFS-1137 churn_cycle=…` with wall time per cycle. After the cycles, it times 2,000 lookup+getattr reads and 2,000 `set_attr` writes against the four survivor files and prints percentiles through a new `report_latency` helper. At the end it drops the engine, records the closed file size, times `RedbMetaEngine::open`, checks the survivors, and prints `SFS-1137 dirty_reopen_us=… closed_file_bytes=… reopened_file_bytes=…`. The database still holds its unpublished local journal, so this is a dirty reopen.

In `crates/studiofs-meta/src/baseline_fixtures.rs`, the new ignored test `baseline_clean_and_dirty_cache_reopen_reference` copies `local-clean.redb` and `local-dirty.redb` with the existing `copy_to_temp` helper. That helper also applies the existing local format upgrade. The test reopens each copy 50 times, checks the published namespace each time, and prints p50/p95/max.

In `crates/studiofs-cache/src/payload_index.rs`, the new ignored test `payload_index_accounting_reference` inserts 4,096 dirty 4 KiB objects, marks them uploading then uploaded, touches each one, and removes half. It asserts the accounting counters (`current_bytes` = 2,048 × 4,096, `dirty_bytes` = 0), times each phase per operation, times a reopen and asserts the counters survive it, and runs the redb 4.x compaction loop, printing time and file size before and after. It then asserts the counters again.

## Concrete Steps

All commands run from the repository root in PowerShell on Windows unless stated. Outputs go under `target/sfs-1137/` and are not committed.

Identity of the sealed release (needs `gh` with read access to the repository):

    git rev-parse v0.2.5^{commit}
        c2ec4fed7b400b7e52e5634e4c1ba116f50db196
    gh release download v0.2.5 -R valandreev/studiofs-cli -D target/sfs-1137/release-v0.2.5 -p 'studiofs-0.2.5-x86_64-pc-windows*' -p 'studiofs-v0.2.5-source.tar.gz.sha256' -p 'linkage-x86_64-pc-windows-msvc.txt'
    (Get-FileHash target/sfs-1137/release-v0.2.5/studiofs-0.2.5-x86_64-pc-windows.zip).Hash
        F3053B559BB3170B30DB719032A8C95730E513B86CE35EE199DBABD8B99D1579   (matches the published .sha256)
    Expand-Archive target/sfs-1137/release-v0.2.5/studiofs-0.2.5-x86_64-pc-windows.zip -DestinationPath target/sfs-1137/release-v0.2.5/extracted -Force
    (Get-ChildItem target/sfs-1137/release-v0.2.5/extracted -Recurse -Filter studiofs.exe | Get-FileHash).Hash
        3209DB3985BF0A83EA3C87920E9A873BF3419AA3D3DA3D7C75DBCAF6146EB74C   (equals binary_sha256 in BUILD-INFO.json)

The published `BUILD-INFO.json` records `source_commit` `c2ec4fed7b400b7e52e5634e4c1ba116f50db196`, `build_command` `cargo build -p studiofs --release --locked --target x86_64-pc-windows-msvc`, rustc `1.95.0 (59807616e 2026-04-14)`, and `cargo_lock_sha256` `3b70bd8c0577bdc0ebe9563f5ac644c515198cfb79f759419c09f4f93bb7e2bf`. The published source tarball hash is `3608ea76d0037d8ec4bd1889eba684f83fcb014973c12b761b9a8f1d2d6a747b` (`studiofs-v0.2.5-source.tar.gz`).

Local rebuild of the tag, without modifying it (needs the `1.95.0-x86_64-pc-windows-msvc` rustup toolchain):

    git worktree add --detach target/sfs-1137/v0.2.5-src v0.2.5
    cd target/sfs-1137/v0.2.5-src
    cargo +1.95.0 build -p studiofs --release --locked --target x86_64-pc-windows-msvc --target-dir ../v0.2.5-target
        Finished `release` profile [optimized] target(s) in 3m 02s
    (Get-FileHash Cargo.lock).Hash
        3B70BD8C0577BDC0EBE9563F5AC644C515198CFB79F759419C09F4F93BB7E2BF   (matches BUILD-INFO)
    (Get-FileHash ../v0.2.5-target/x86_64-pc-windows-msvc/release/studiofs.exe).Hash
        E057301F10236C90AD67AC7B8833DE19CE30C851E6492190072960AD380D31FD

Remove the helper worktree when it is no longer needed with `git worktree remove target/sfs-1137/v0.2.5-src`.

Baseline tests (each line's result is the recorded evidence; debug profile):

    cargo test --locked -p studiofs-meta --test baseline_fixture_manifest
        2 passed (pinned_fixtures_match_manifest_checksums, pinned_fixture_directories_are_fully_listed)
    cargo test --locked -p studiofs-meta --lib baseline_fixtures
        11 passed; 2 ignored (the regenerator and the reopen reference probe)
    cargo test --locked -p studiofs-meta --features test-successor --lib baseline_fixtures
        13 passed; 2 ignored (adds the two local-revision resume/upgrade tests)
    cargo test --locked -p studiofs-meta --lib opens_redb_4
        2 passed (redb 4.1 and 4.3 metadata fixtures)
    cargo test --locked -p studiofs-meta --lib redb_engine::tests::format
        3 passed (format-info encoding)
    cargo test --locked -p studiofs-cache --lib payload_index
        3 passed; 2 ignored (0.2.5 payload-index fixture: decode, newer-revision refusal, legacy rollback; ignored: the fixture regenerator and the accounting reference probe)
    cargo test --locked -p studiofs-cache --lib cache_index_opens_redb_4
        2 passed (redb 4.1 and 4.3 cache-index fixtures)
    cargo test --locked -p studiofs-cache --lib scrub_cursor_survives_index_reopen
        1 passed (fresh cache index reopen)
    cargo test --locked -p studiofs-meta --lib local_upload_ledger_survives_reopen_until_remote_ack
        1 passed (fresh database upload ledger across reopen)

Named disposable copies for upgrade and rollback work (Git Bash; safe to repeat):

    D=target/sfs-1137/disposable; rm -rf $D; mkdir -p $D
    for f in crates/studiofs-meta/tests/fixtures/baseline-0.2.5/{local-clean,local-dirty,snapshot-artifact}.redb crates/studiofs-cache/tests/fixtures/payload-index-0.2.5.redb; do
      b=$(basename $f .redb); cp $f $D/$b.redb5-upgrade.redb; cp $f $D/$b.redb4-rollback.redb; done
    sha256sum $D/*

Each copy hashes to its sealed original. The `.redb5-upgrade` copies are for opening with the redb 5 build. The `.redb4-rollback` copies are for the "open with redb 5, close cleanly, then reopen with the 0.2.5 binary" sequence. Never point either build at the files under `crates/`.

Windows reference run (release profile, three repetitions; the loop below produced the recorded logs):

    $out = "target/sfs-1137/reference"; New-Item -ItemType Directory -Force $out | Out-Null
    $env:STUDIOFS_REDB_CHURN_FILES = "1024"; $env:STUDIOFS_REDB_CHURN_COMPACT = "1"
    foreach ($run in 1..3) {
      cargo test --release --locked -p studiofs-meta --lib -- --ignored --nocapture --exact redb_engine::tests::local_metadata_churn_redb_growth_workload *> "$out/churn-run$run.log"
      cargo test --release --locked -p studiofs-meta --lib -- --ignored --nocapture --exact baseline_fixtures::baseline_clean_and_dirty_cache_reopen_reference *> "$out/fixture-reopen-run$run.log"
      cargo test --release --locked -p studiofs-cache --lib payload_index_accounting_reference -- --ignored --nocapture *> "$out/cache-accounting-run$run.log"
    }
    Remove-Item Env:STUDIOFS_REDB_CHURN_FILES, Env:STUDIOFS_REDB_CHURN_COMPACT

Every run printed `1 passed`. Summarize the `SFS-1137` and `SFS-733` lines from the logs into median, min, max per metric; the summary used here is in `target/sfs-1137/reference-summary.txt`.

## Validation and Acceptance

Acceptance for this plan is observable as follows. The manifest test passes with 2 tests run, and the sealed redb fixtures still hash to `local-clean.redb` `5e91c74a69dd2d1bedf8af4afc007ee9d0838c2140af214927cfdfb67a199832`, `local-dirty.redb` `1b18ee0efa336a30a3f6c495171e6ae37e105287d0aaf98151eacae8f4394694`, `snapshot-artifact.redb` `0ddc78d03fd28e4f1474fa5ca3ec4f8bc6c27ba824d5412f0657eb49c8943b74` and `payload-index-0.2.5.redb` `a18bb8e6b33c630ca18e50540d6c55a8d31e1c6a71d1bbbd157be75886840d47` after every test and probe run. The other 36 manifest entries are verified by the same test. Every baseline test command above reports a nonzero passed count. `git diff v0.2.5 -- crates/*/tests/fixtures` stays empty, and the tag still resolves to `c2ec4fed…`.

### Before/after test matrix

"Before" is redb 4.4.0, run in this plan. "After" is the same test on the SFS-1138 redb 5.x branch, still to be run. A state marked "planned" has no test yet; SFS-1138 or its follow-up owns it.

Fresh database (created by the build under test). Before: `payload_index_accounting_reference`, `local_metadata_churn_redb_growth_workload` (initial size 1,056,768 bytes), `scrub_cursor_survives_index_reopen` and every `temp_engine()`-based unit test. After: the same tests on redb 5, expecting a smaller fresh file (4.6.0's 72 KiB start), so file-size comparisons are recorded, not asserted.

Clean 0.2.5 cache (empty local journal). Before: `baseline_clean_cache_has_no_unpublished_journal`, `baseline_clean_and_dirty_cache_reopen_reference` (note: this probe times reopens of the copy after `copy_to_temp` has already upgraded and rewritten it with the build under test, so it is not a first open of untouched 0.2.5 bytes), `opens_redb_4_1_database_without_studiofs_format_migration`, `opens_redb_4_3_database_without_studiofs_format_migration`. After: the same tests, plus a planned first-open timing of an untouched 0.2.5 copy by redb 5 (the upgrade open inside `copy_to_temp`, timed separately), plus a planned rollback check: open `local-clean.redb4-rollback.redb` with redb 5, close cleanly, then open it with the real 0.2.5 binary (`studiofs.exe` hash `3209db39…`).

Dirty 0.2.5 cache (unpublished journal). Before: `baseline_dirty_cache_keeps_unpublished_journal`, the `test-successor` tests `baseline_dirty_cache_local_revision_resumes_at_every_boundary` and `baseline_dirty_cache_local_revision_upgrades_explicit_revision_6`, `baseline_dirty_cache_local_revision_refuses_successor_without_writes`, and the churn workload's dirty reopen. After: the same tests, plus the planned rollback check on `local-dirty.redb4-rollback.redb`. That check must show that the unpublished `unpublished-dir` mkdir and the 14-day trash settings survive.

Uploading. Before: `baseline_payload_index_fixture_decodes_with_current_binary` (sealed payload index with dirty and uploading entries), `baseline_payload_index_fixture_legacy_transition_rolls_back_as_one_transaction`, `cache_index_opens_redb_4_{1,3}_database_and_preserves_rows`, `local_upload_ledger_survives_reopen_until_remote_ack` (fresh database only), and `payload_index_accounting_reference`. After: the same tests, plus a planned rollback check on `payload-index-0.2.5.redb4-rollback.redb`. Gap: no sealed 0.2.5 metadata fixture is asserted to contain `local_upload_ledger` rows, so the upload ledger is upgrade-tested only on databases the current build creates.

Read-only. Before: `baseline_snapshot_artifact_opens_read_only` and `baseline_serving_checkpoint_decodes_format_4` (both open a copy of the sealed snapshot artifact), and the `ReadOnlyDatabase::open` fast paths in `RedbMetaEngine::open` and `CacheIndex::open`. After: the same tests. Gap, planned: a mixed-version test showing that a redb 5 read-only open beside a live redb 4.4 read-only handle returns `LockProtocolMismatch` and that StudioFS reports it as a typed error. The redb 5.0.0 changelog names this case.

Absent infrastructure, not run in this plan: the `#[ignore]` PostgreSQL and S3 tests that need `.env` services (all of `pg_engine/tests`, remote upload paths); the `published-volume-fixture-capture` scenario, which needs Docker and network; native Linux FUSE and macOS macFUSE mounts, which this Windows host does not have; and mounted WinFSP `studiofs-e2e` scenarios. WinFSP is available on this host but was out of scope for a no-dependency-change evidence task. The SFS-1138 after-column should add at least one mounted WinFSP scenario on the redb 5 binary.

### Windows reference run (redb 4.4.0, before any dependency change)

Host: Intel Core Ultra 9 275HX (24 cores / 24 threads), 95.4 GiB RAM, Windows 11 Pro 10.0.26300 build 26300.9974, NTFS on an SK hynix HFS001TEJ9X115N NVMe SSD (`target/` is on the same volume), Balanced power plan, Microsoft Defender real-time protection active with some exclusions configured (not inspected per path). Toolchain for the probes: rustc 1.100.0 (`0ef1bc386`, 2026-11-09), `--release --locked`, source `874fa9ac47bc6ff915a2fa02ba8ca37d2706e711` plus this plan's probes. redb 4.4.0. Repetition: three separate `cargo test` processes per probe, run back to back on an otherwise interactive desktop. Values are median [min–max] of the three runs. Latency percentiles are within one run of 2,000 samples, then summarized across runs.

Local metadata churn (1,024 files per cycle, four cycles, four survivor files):

    per-file churn time (≈20 metadata ops)  cycle0 884 µs [862–926], cycle1 891 [883–895], cycle2 898 [885–943], cycle3 905 [886–912]
    file size initial                       1,056,768 bytes (all runs)
    file size after 4 cycles                8,425,472 bytes [8,425,472–12,636,160]; event_log 106,518 rows (all runs)
    compaction (4.x compact loop = Balanced) 34.3 ms [27.1–44.6]; -> 7,110,656 bytes (all runs)
    file size after 2,000 set_attr + close  14,209,024 bytes (all runs)
    dirty reopen (unpublished journal)      12.9 ms [9.3–14.5]; no further growth (all runs)

Read and write metadata latency on the churned and compacted database (single-threaded, warm, measured after compaction so the SFS-733 workload is unchanged):

    lookup+getattr  p50 4.4 µs [4.2–4.5]  p95 5.2 [4.6–5.5]  p99 9.9 [8.2–12.4]  max 38.5 [34.3–237.3]
    set_attr        p50 28.0 µs [26.3–28.4] p95 37.4 [31.3–41.3] p99 80.6 [68.5–81.0] max 531.9 [414.5–577.9]

Run 1 of the churn set reported 12,636,160 bytes at `cycle-0003` while runs 2 and 3 reported 8,425,472 bytes; row counts and the compacted size were identical, so this is redb allocation variance, and SFS-1138 should compare medians. Raw logs: `target/sfs-1137/reference-r2/churn-run{1,2,3}.log`. The superseded first set (latency writes before compaction) is kept in `target/sfs-1137/reference/`.

Clean and dirty reopen of the sealed 0.2.5 local caches (50 reopens per run, after the existing format upgrade in `copy_to_temp`):

    local-clean.redb  p50 9.3 ms [8.6–13.4]  p95 12.7 ms [11.5–15.3]  file 118,784 bytes
    local-dirty.redb  p50 9.6 ms [9.4–13.4]  p95 13.2 ms [11.5–15.5]  file 122,880 bytes

Payload-index cache accounting (4,096 objects × 4 KiB; each operation is its own durable commit):

    upsert dirty                 674 µs/op [637–2163]
    mark uploading + uploaded    1415 µs/object [1317–1576]
    touch_access                 824 µs/op [727–889]
    remove                       929 µs/op [728–2539]
    final accounting             current_bytes 8,388,608, dirty_bytes 0, evictable_bytes 8,388,608 (asserted, all runs)
    reopen                       7.2 ms [7.0–13.8]
    compaction                   9.8 ms [8.6–35.9]; 552,960 -> 450,560 bytes (all runs)

The probes do not measure foreground latency under a mounted, concurrent workload. The mounted WinFSP perf path (`studiofs perf`, `docs/perf/studiofs-perf-command.md`) was not run.

## Idempotence and Recovery

Every step is repeatable. The probes and tests create fresh temp directories under `target/` and delete them when the process ends. The disposable-copy command deletes and recreates its directory. The tag worktree under `target/sfs-1137/v0.2.5-src` is detached and can be removed with `git worktree remove`. Do not run the fixture regenerators (`regenerate_baseline_0_2_5_fixtures`, `regenerate_baseline_payload_index_fixture`); they require `STUDIOFS_REGENERATE_BASELINE_FIXTURES=1` and would rewrite sealed files. If the manifest test ever fails, restore the fixture with `git checkout -- <path>` and find which process opened the sealed path for writing.

## Artifacts and Notes

Raw logs, kept locally and not committed: `target/sfs-1137/tests/*.log` (baseline test runs), `target/sfs-1137/reference/{churn,fixture-reopen,cache-accounting}-run{1,2,3}.log`, `target/sfs-1137/reference-summary.txt`, `target/sfs-1137/v0.2.5-build.log`, `target/sfs-1137/release-v0.2.5/` (published assets and the extracted `BUILD-INFO.json`), and `target/sfs-1137/upstream/` (crates.io version list and the redb `CHANGELOG-v5.0.0.md`).

A representative churn line after compaction:

    SFS-733 checkpoint=after-compaction … redb=LocalStorageDiagnostics { physical_file_bytes: Some(7110656), allocated_pages: Some(1772), leaf_pages: Some(1740), branch_pages: Some(31), tree_height: Some(5), stored_bytes: Some(6459842), metadata_bytes: Some(534781), fragmented_bytes: Some(263489), page_size_bytes: Some(4096), first_local_event_seq: Some(1), next_local_event_seq: Some(108519), … }

## Interfaces and Dependencies

No interface or dependency changes. The probes use existing APIs only: `RedbMetaEngine::{open, init_root, set_format_info, lookup, get_attr, set_attr, readdir, compact_local_storage, local_storage_diagnostics}`, the `baseline_fixtures::copy_to_temp` and `assert_published_namespace` test helpers, and `CacheIndex::{open, upsert, mark_uploading, mark_uploaded, touch_access, remove, stats}` with `redb::Database::compact`. The redb dependency stays at the workspace `redb = "4.3"` requirement, locked to 4.4.0. Changing it is SFS-1138.

Revision note (2026-11-30): initial version written while executing SFS-1137; it records all evidence gathered and leaves only the SFS-1138 after-column open.

Revision note (2026-11-30, review round 1): clarified that the fixture reopen probe times an already-upgraded copy and added a planned first-open timing; listed redb 5 API-only breaks; added a note on post-compaction growth.

Revision note (2026-11-30, review round 2): moved the churn latency samples after compaction so the 2,000 `set_attr` writes no longer change the SFS-733 compaction workload, then reran the churn probe three times and replaced its numbers (compacted size is now 7,110,656 bytes; the file growth is attributed to the first writes after compaction rather than to reopen). Recorded pass evidence for `scrub_cursor_survives_index_reopen` and `local_upload_ledger_survives_reopen_until_remote_ack`, which the matrix cites; corrected the ignored counts to 2 after the probes were added; replaced the prose `Expand-Archive` step with exact commands; the cache probe now passes the operation count to its per-op helper (output unchanged).
