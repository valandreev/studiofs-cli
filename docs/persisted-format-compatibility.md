# Persisted-Format Audit And Forward-Compatibility Policy

The [0.3.0 rolling upgrade](#030-rolling-upgrade) extends the
accepted 0.2.5 baseline and
[ADR 0018](adr/0018-version-identities-and-capability-model.md).
Its rollback requirements apply to that release only. For every release,
verify the [client compatibility requirements](#scope-and-binding-decisions)
across supported versions.

This page lists every boundary where StudioFS persists bytes that another
binary, another release, or a later process of the same binary reads back. For
each one it records the current version identity, how strict the reader is
today, who writes it, what a successor may change, and how the 0.2.5 binary
must fail when it meets something it does not understand. The boundary audit
retains historical references from `main` at `f9e258cf`. Use the baseline table
below for the 0.2.5 release identities.

## 0.2.5 baseline identities

These production identities carry forward to 0.3.0 unless a release is
specified. The local revision 7, checkpoint 5 and event tag 22 in the
[test successor](#test-successor) are test fixtures only.

| Boundary | Baseline identity and accepted encodings | Source |
|---|---|---|
| PostgreSQL schema | `payload_gc` 2. Revision 1 for `core`, `client_sessions`, `checkpoint_encodings`, `format_fences`, `event_publication_fence` and `maintenance_fence`. | [`POSTGRES_*_SCHEMA`](../crates/studiofs-meta/src/version.rs) and [`MIGRATIONS`, including `FORMAT_FENCES` and `MAINTENANCE_FENCE`](../crates/studiofs-meta/src/pg_engine/migrations.rs) |
| Valkey (from 0.2.7) | All eight layout components at 1. The registry and installed `studiofs_meta_v1` library must match the expected Lua checksum. | [`REDIS_LAYOUT_VERSION`, `RedisLayoutComponent::ALL`](../crates/studiofs-meta/src/redis_engine/keyspace.rs), [`studiofs_meta_v1_checksum`](../crates/studiofs-meta/src/redis_engine/lua_library.rs) |
| Shared metadata | `FormatInfo.format_version` 7 on both backends, also `metadata_state.metadata_format_version` 7 on PostgreSQL. Write requirement 1 and initial policy epoch 1. | [`SHARED_VOLUME_FORMAT`, `SHARED_WRITE_REQUIREMENT`](../crates/studiofs-meta/src/version.rs), [`CURRENT_FORMAT_VERSION`](../crates/studiofs-meta/src/schema.rs), [`INITIAL_POLICY_EPOCH`](../crates/studiofs-meta/src/volume_protocol.rs) |
| Local redb | Independent revision 6. Payload index format 2, entry encoding 3. The derived 0.2.8 eviction index can be ignored by earlier readers. | [`LOCAL_METADATA_LAYOUT`](../crates/studiofs-meta/src/version.rs), [`INDEX_FORMAT_VERSION`, `ENTRY_ENCODING_VERSION`, `EVICTION_ORDER_TABLE`](../crates/studiofs-cache/src/payload_index.rs) |
| Metadata events | Read/write `SFS-EVT` wire 1, read legacy ordinals 0–14. Shared baseline tags 1–15 and 19–21, reserved 16–17, local only 18. Readers from 0.2.7 also understand gated tag 23. | [`META_EVENT_READ_VERSIONS`, `META_EVENT_WRITE_VERSION`, `EVENT_CODECS`](../crates/studiofs-meta/src/events.rs), [`batches_for_protocol`](../crates/studiofs-meta/src/shared_metadata/replication/coordinator.rs) |
| Serving checkpoint | Read formats 1–4 with schema 1. Keep writing untagged format 4/schema 1 as the bootstrap and pruning anchor. | [`SERVING_CHECKPOINT_FORMAT`, `SERVING_CHECKPOINT_SCHEMA` and their baseline constants](../crates/studiofs-meta/src/version.rs), [`ServingCheckpoint`](../crates/studiofs-meta/src/snapshot.rs) |
| Payload objects | Read immutable STFS v2 and v3 from any 0.2.x release, including after legacy volume adoption. Preserve SFEC v1 frames (1 MiB and 64 KiB) and encryption config 1. | [`VERSION`, `VERSION_V3`](../crates/studiofs-data/src/object.rs), [`SFEC_VERSION`, `DEFAULT_SFEC_FRAME_SIZE`, `SMALL_SFEC_FRAME_SIZE`](../crates/studiofs-data/src/envelope.rs), [`CURRENT_ENCRYPTION_FORMAT_VERSION`](../crates/studiofs-meta/src/schema.rs) |
| Snapshot artifacts | Format 1/schema 1, with a separately checked embedded volume header. | [`SNAPSHOT_ARTIFACT_FORMAT_VERSION`, `SNAPSHOT_ARTIFACT_SCHEMA_VERSION`](../crates/studiofs-vfs/src/snapshot_worker.rs), [mount checks](../crates/studiofs-vfs/src/snapshot_mount.rs) |
| Metadata dumps | 0.2.5–0.2.6 read/write v5 (PostgreSQL). From 0.2.7 read v5/v6 and write v6 with the source backend. | [`DUMP_V5`, `DUMP_VERSION`](../crates/studiofs/src/cli/dump_load.rs) |

The volume policy requires `event.codec.v1`, `payload.stfs.v2`,
`payload.stfs.v3` and `payload.sfec.v1` for reads. It requires
`event.codec.v1`, `payload.stfs.v3` and `payload.sfec.v1` for writes and
`maintenance.payload_gc.v2` for maintenance. The client declares support for
all four read capabilities in both its read and write sets. New policy records
mark the five capabilities required and start with no optional capabilities.
[Capability sets](../crates/studiofs-meta/src/compat.rs) and
[policy initialization](../crates/studiofs-meta/src/volume_protocol.rs).

Valkey accepts a missing `proto` only for shared format 7 with `publication_epoch=0` and `write_requirement=1`, the unactivated 0.2.7–0.2.8 baseline.

### Format freeze

The release-candidate seal records the source commit, generator commands and
fixture SHA-256 values in the [fixture capture manifest](../crates/studiofs-meta/tests/fixtures/baseline-0.2.5/manifest.json).
It also records the test-successor build manifest with its declared changes
and the hashes of both binaries. Once sealed, any change to a persisted format
in 0.2.5 requires a new seal and fresh acceptance evidence for the affected
boundary. Run the [fixture manifest tests](../crates/studiofs-meta/tests/baseline_fixture_manifest.rs)
to catch byte drift and unlisted files. Pair them with decode and compiled-binary checks
to detect changes in format behavior.

The crash recovery tests pinned the format-7 `FormatInfo` and v5 dump from the working tree
based on `7fe972358f9e48655249739ae7c8415bcac5504d` with uncommitted changes.
The manifest records the fixture seal and the binaries used for local
acceptance. Final release acceptance requires evidence from the clean candidate.

See the [release acceptance matrix](release-notes/v0.2.5.md#release-acceptance)
for the current seal status.

### redb 5 storage engine (0.2.6)

0.2.6 moves the local metadata and payload-index files from redb 4.4.0 (0.2.5)
to redb 5.0.0 ([redb upgrade](https://linear.app/valandreev/issue/SFS-1138)).
[storage compatibility](https://linear.app/valandreev/issue/SFS-1139) audited the stored
bytes and found no incompatible encoding, so no identity changes: local layout
revision 6, payload index format 2 / entry encoding 3, shared format 7, event
wire 1 and checkpoint format 4 stay as listed above, and no local migration
or `Legacy` table type is needed.

| Layer | Who encodes it | redb 4.4.0 → 5.0.0 |
|---|---|---|
| Physical file | redb | Same magic number and file format version 3 in both. redb 5 adds a god-byte flag (`PRIMARY_UNFLUSHED`, value 8) that is set only in the multi-process concurrency modes; StudioFS opens every file in the default `ExclusiveWriter` mode, so the flag is never written, and redb 4.4 ignores unknown god-byte bits. |
| Table key/value types | redb native | Every table in `redb_engine/layout.rs`, `redb_engine/logical_usage.rs` and `payload_index.rs` uses only `u8`, `u64`, `i64`, `u128`, `&str` and `&[u8]` (full inventory in `.agent/execplans/SFS-1137-redb-025-baseline.md`). None uses `Option<&str>`, `Option<String>`, `Option<bool>` or `Option<char>`, the types whose encoding redb 5 changed, and no multimap table exists. |
| Custom `Value`/`Key` types | StudioFS | None. No StudioFS type implements redb's `Value` or `Key`, so redb 5's silent-misread warning does not apply. |
| Record bytes | StudioFS | `FormatInfo`, volume settings and the local header are JSON; events are `SFS-EVT`; checkpoints, inodes, dentries, slices, ledger and payload-index rows are StudioFS manual or Postcard encodings stored as `&[u8]`. They do not depend on the redb version. |

Evidence:

- On copies of the sealed 0.2.5 fixtures, `baseline_caches_round_trip_through_redb_5_compaction`
  (clean and dirty metadata caches) and
  `baseline_payload_index_fixture_round_trips_through_redb_5_compaction`
  compare the logical state before and after a full redb 5 compaction and
  reopen: header, local revision 6, replay cursor and floor, journal positions
  and rows, serving checkpoint export, payload entries, replay order and byte
  accounting. `damaged_local_cache_fails_closed_without_reset` and
  `damaged_payload_index_fails_closed_without_reset` show that a damaged redb
  header is an error in mount, format-upgrade and payload-index open paths,
  and that the file is neither recreated nor rewritten.
  `pinned_fixtures_match_manifest_checksums` confirms that the pinned bytes do not change.
- With the published 0.2.5 Windows binary (SHA-256 `3209db39…eb74c`) and the
  0.2.6 build, one client root and cache were mounted on WinFSP in the order
  0.2.5 → 0.2.6 → 0.2.5 → 0.2.6 (cache created by 0.2.5) and 0.2.6 → 0.2.5
  → 0.2.6 (cache created by 0.2.6). Each pass read every earlier file,
  wrote, overwrote and deleted files, and stopped cleanly with uploads
  throttled, so the next binary received unpublished events and dirty
  payloads. `compatibility` from both binaries reported `compatible_rw`,
  layout 6 and the same unpublished event count after every stop. A final
  pass drained the pending work and a fresh client read every file. The
  procedure and results are in
  [storage compatibility rollback evidence](#rollback-evidence) below.
- The status command in 0.2.5 and early 0.2.6 builds rewrote stopped cache
  files. The fix moves status to read-only inspection of metadata and
  payload counters. Status reports unavailable counters when it cannot
  acquire a read lock. Existing mounted process diagnostics remain available
  for an ordinary busy metadata file.

Concurrent ownership of a local cache by different clients is unsupported.
StudioFS keeps redb's default `ExclusiveWriter` mode. redb 4.4.0 and 5.0.0
exclude each other's writable handles on the same path. A 5.0.0 reader
reports a protocol mismatch when a 4.4.0 reader holds the older byte-range
locking layout. Both ordinary contention and a protocol mismatch are
terminal for that probe. An interrupted writer can leave a file that needs
repair, which the regular writer recovers under its exclusive lock. Snapshot
metadata uses shared read-only locks. The supported rollback is sequential,
after clean unmount. On Linux, redb 4.2 and earlier used a different
whole-file locking mechanism and are outside this compatibility baseline.

#### redb 5.0.1 patch update

StudioFS 0.3.2 uses redb 5.0.1 instead of 5.0.0. The patch keeps file
format version 3 and the same lock protocol, so there is no identity change and no
migration. A disposable check on Linux wrote metadata and payload-index files with
one version, then opened, updated, compacted and reopened them with the other, in
both directions. Values from 40 bytes to 61,000 bytes read back exactly, and each
version refused a writer while the other held the file. 5.0.1 also recovered files
that an aborted 5.0.0 process left behind.

`compact()` in 5.0.0 could stop early and leave free space when values larger than a
page sat above smaller ones. 5.0.1 reclaims it, which
`local_storage_compaction_reclaims_space_among_large_and_small_values` checks through
the production compaction path. Reclaiming more space makes compaction of such files
take longer. 5.0.1 also applies
`Builder::set_check_integrity_on_open` to read-only opens. StudioFS does not set that
option, so its read-only opens behave as before.

#### Rollback evidence

Run on 2026-11-30, Windows 11 with WinFSP, against the `.env` RustFS bucket
and PostgreSQL in an isolated `search_path` schema. Binaries: the published
v0.2.5 `studiofs.exe` (SHA-256
`3209db3985bf0a83ea3c87920e9a873bf3419aa3d3da3d7c75dbcaf6146eb74c`) and
`cargo build --release --locked -p studiofs` at `6864c527` (redb 5.0.0,
`studiofs 0.2.6-dev.3`, SHA-256
`2ea85edfee00471613ae712747a4de840b3ed1637e4b397825eefe2e6df51f2e`). The
uncommitted driver script and per-step logs were kept under
`target/sfs-1139/` (run `r3`).

Each sequence used one `STUDIOFS_CLIENT_ROOT` and `--cache-dir`. Every pass
mounted, waited until the drive accepted writes, verified every earlier file
by SHA-256 and every deleted file as absent, wrote a small file, a 3 MiB file
and a shared overwrite, deleted the previous pass's 3 MiB file, and unmounted
with `studiofs umount` (process exit 0). Passes other than the last mounted
with `--upload-limit 2` and wrote a 24 MiB file, so each stop left work
unpublished. After each stop both binaries ran `compatibility`,
`upgrade --dry-run` and `status` on the stopped cache. Finally the last binary
mounted the cache again next to a freshly discovered 0.2.6 client, which had
to read every file before both stopped.

| Sequence | Unpublished events after each stop (both binaries agree) | Result |
|---|---|---|
| 0.2.5 (init) → 0.2.6 → 0.2.5 → 0.2.6 | 34, 16, 49, 13, then 0 after the drain pass | All reads, writes, deletes and the fresh-client check passed |
| 0.2.6 (init) → 0.2.5 → 0.2.6 | 33, 26, 50, then 0 after the drain pass | All reads, writes, deletes and the fresh-client check passed |

All 173 functional checks passed. Every `compatibility` report from either
binary was `compatible_rw` with local layout 6 and shared format 7, and every
`upgrade --dry-run` reported no schema migrations and format 7 unchanged. The only
recorded differences were the 18 `status` runs, which rewrite the stopped
file in both versions (see above). Not covered by storage compatibility: native Linux FUSE
and macOS macFUSE, an interrupted (unclean) stop before rollback (later covered
by Windows, Linux and macOS validation), and a 0.2.5 rollback after a 0.2.6 local compaction
(covered by [compaction rollback](#rollback-after-compaction-evidence) below).

#### Rollback after compaction evidence

Run `r4` on 2026-12-01, macOS (Apple M5) with macFUSE. Binaries: published
v0.2.5 `studiofs` (redb 4.4.0, SHA-256
`ce0cf7162ac776242e63eaf6c5599257b226d37d7890384edb94e292aad3fbd9`) and
`cargo build --release --locked -p studiofs` at `890cf52f` (redb 5.0.0,
`studiofs 0.2.6-dev.13 (890cf52f)`, SHA-256
`ebfc7d81eff7f8068e3be8d3994673583eeef9ca7e0c960b62a87784d74645cc`). Driver:
`tools/release/compaction_rollback.py` (unit tests in
`tools/release/test_compaction_rollback.py`); artifacts are kept under
`target/sfs-1161/r4/` (`results.json`, `driver.log`, per-step logs).

The run used disposable PostgreSQL and RustFS from `docker/compose.e2e.yml`
instead of the `.env` services, as macOS validation did: the `.env` S3 access key is
shorter than the 8 characters the driver needs to redact it from logs, and the
host has no `psql`, so a shim runs it inside the Compose PostgreSQL container.
To reproduce (credentials are the Compose defaults):

```bash
cargo build --release --locked -p studiofs
export STUDIOFS_E2E_POSTGRES_PORT=25561 STUDIOFS_E2E_RUSTFS_PORT=29561 STUDIOFS_E2E_RUSTFS_CONSOLE_PORT=29562
docker compose -p sfs1161-compaction -f docker/compose.e2e.yml up -d --wait postgres rustfs
mkdir -p target/sfs-1161/shim
printf '#!/bin/bash\nshift\nexec docker exec -i sfs1161-compaction-postgres-1 psql -U studiofs -d studiofs "$@"\n' \
  > target/sfs-1161/shim/psql && chmod +x target/sfs-1161/shim/psql
PATH="$PWD/target/sfs-1161/shim:$PATH" \
STUDIOFS_S3_ENDPOINT=http://127.0.0.1:29561 STUDIOFS_S3_BUCKET=sfs1161-compaction \
STUDIOFS_S3_ACCESS_KEY=rustfsadmin STUDIOFS_S3_SECRET_KEY=rustfsadmin \
STUDIOFS_TEST_PG_DSN=postgres://studiofs:studiofs@127.0.0.1:25561/studiofs \
python3 tools/release/compaction_rollback.py <run-id>
docker compose -p sfs1161-compaction -f docker/compose.e2e.yml down -v
```

0.2.6 compacts only the local metadata redb (`<vol>.db`) in production;
`index/cache.redb` has no production compaction path (`db.compact` appears only
under `#[cfg(test)]` in `crates/studiofs-cache/src/payload_index.rs`). On the
metadata redb, both `run_startup_local_metadata_compaction`
(`crates/studiofs-vfs/src/vfs.rs`) and `background_local_metadata_compaction`
(`crates/studiofs-vfs/src/vfs/workers.rs`) call the same production
`RedbMetaEngine::compact_local_storage`
(`redb::Database::compact(CompactionMode::Balanced)`). In diagnostic idle runs
on macOS (`r1`, 30 min with `--upload-limit 1`; `r2`, 32 min with 0 pending
uploads and the metadata redb at 23,072,768 B / 95.2% fragmented), the
background worker did not compact. With throttled uploads pending,
`background_epoch_finalizer` polls `run_meta_maintenance` at ~33 Hz and
contends with the worker's `active_calls == 1` guard. With no pending uploads
the activity generation still kept moving (dentry cache 4,052 → 4,056 at
+5 min); the suspected source is periodic macOS `statfs()` calls, which reach
`StudioVfs::statfs()` → `sync_meta()`. The release run therefore uses the
startup compaction path of the unmodified 0.2.6 binary on a heavily
fragmented, dirty database:

1. **0.2.6 churn and dirty stop (`mount1.new.log`):** 0.2.6 initialized
   `sfs1161-r4` and mounted it with `--upload-limit 2`. It wrote
   `s1-new/small.txt`, `s1-new/random-3m.bin` and `shared/overwrite.txt`,
   created 1,000 files with 2 KiB `user.sfs1161` xattrs, renamed them, kept 200
   interleaved survivors (each rewritten with content) and unlinked 800
   (12,919 local event-log rows pruned). The live metadata redb settled at
   17,293,312 B with 16,106,725 B (93.1%) fragmented. 0.2.6 then wrote a 24 MiB
   incompressible file (`s1-new/pending-24m.bin`) and stopped cleanly (exit 0,
   mount gone, `lsof` clean). The stopped metadata redb was 10,489,856 B, with
   14 unpublished events (both binaries agree) and 6 pending uploads.
2. **0.2.6 compaction and zero-write clean stop (`mount2.new.log`):** 0.2.6
   remounted the cache (`--upload-limit 2`, no write probe).
   `run_startup_local_metadata_compaction` logged
   `startup compacted local metadata storage elapsed_ms=196`, and
   `.studiofs-runtime-stats` reported
   `metadata_redb_compaction_last_result_compacted=1` with
   `last_success_bytes_before=10,489,856` → `last_success_bytes_after=2,281,472`
   (−78.3%). While still mounted, the file measured 4,558,848 B on disk; the
   clean stop, with no user writes after compaction, left that size unchanged.
3. **Stopped-cache probes before rollback:** 0.2.6 `compatibility`,
   `upgrade --dry-run` and `status --verbose`, plus 0.2.5 `compatibility` and
   `upgrade --dry-run`, all exited 0, left both redb files byte-identical,
   reported `Overall: compatible_rw` and `Layout: 6`, and agreed on 10
   unpublished events with 6 pending uploads. 0.2.5 `status` is skipped here
   because it rewrites a stopped cache, so 0.2.5 `mount` opened exactly the
   bytes 0.2.6 compacted.
4. **0.2.5 rollback, read/write/delete and drain (`mount3.old.log`):**
   Published v0.2.5 mounted the compacted dirty cache, logged
   `replayed_dirty_payloads=6 restored_live_extents=6`, and ran its own startup
   compaction on the redb 5-compacted file (`elapsed_ms=77`). It read every
   file by SHA-256: the three `s1-new`/`shared` files, the 24 MiB pending file
   and all 200 churn survivors; all 800 deleted churn paths were absent. It
   then wrote `s2-old/small.txt` and `s2-old/random-3m.bin`, overwrote
   `shared/overwrite.txt`, deleted `s1-new/random-3m.bin`, and read everything
   again. A freshly discovered 0.2.6 client read every surviving file
   (including all 200 churn survivors) and confirmed every deletion. After the
   clean stop both binaries reported 0 unpublished events and 0 pending
   uploads.

| Stage | Metadata redb size | Unpublished / pending uploads | Result |
|---|---|---|---|
| 0.2.6 churn + dirty stop | 17,293,312 B live (93.1% fragmented) → 10,489,856 B stopped | 14 / 6 | Clean stop, `lsof` clean |
| 0.2.6 startup `compact_local_storage()` + zero-write stop | 10,489,856 B → 2,281,472 B (196 ms); 4,558,848 B on disk while mounted and after the stop | 10 / 6 | `last_result_compacted=1` |
| 0.2.5 rollback + fresh 0.2.6 convergence + clean stop | 4,558,848 B (`index/cache.redb` 204,800 B) | 0 / 0 | Every read, write, delete and fresh-client check passed |

93 of 94 checks passed. The single non-fatal failure is the known 0.2.5
`status` rewrite of a stopped cache on the final probe pass (`passed: true`,
`destroy` exit 0). Both redb files kept the same `(st_dev, st_ino)` for the
whole run, so the cache was not reset, and every clean stop exited 0 with no
residual handles reported by `lsof`.

#### Mixed release rollout

For a format-7 volume created by 0.2.5, run
`studiofs compatibility <volume>` and `studiofs mupdate <volume> --dry-run`
before mounting with 0.2.6. Both commands should report `compatible_rw` and
the dry run should list no schema migrations and show format 7 unchanged.
Use separate local caches for concurrent mounts. For rollback on the same
cache, stop its mount cleanly and follow the sequential rollback procedure
above. Pending work belongs to its original cache until it publishes.

The [mixed-release mounted matrix](tests.md#published-025-and-workspace-release-matrix)
runs both releases side by side on a volume that 0.2.5 creates and populates
earlier in the same run. Each mount has its own cache. The matrix also mounts
each release on a fresh cache that bootstraps from the other release's
checkpoint. This is how one client switches releases. It also covers warm
event replay across a stopped peer and offline process restart. It never
reopens one release's cache with the other release, so it does not test
same-cache rollback. The sequential rollback evidence with and without compaction
above and the redb 5 compaction fixture tests cover the local redb and payload
index.

## Scope and binding decisions

- The baseline is 0.2.5. This policy guarantees behavior between releases in
  the window below. Pre-0.2.5 clients have no interoperability with 0.2.5.
  Volumes from 0.2.0–0.2.4 are adopted only through `studiofs mupdate`.
- **Explicit BYOS exception (0.3.6).** Only a volume explicitly activated
  for BYOS may exclude otherwise supported clients under the following
  rules. Require BYOS-capable 0.3.6+ peers for mount, replay, publication
  and maintenance. Both namespace and history capabilities stay required
  after retirement. Preserve unpublished work for capable recovery before
  replaying any local claims. Ordinary volumes retain full interoperability.
  [ADR 0024](adr/0024-byos-attachment-contract.md) specifies the internal
  proof and outstanding gates. Public activation remains unavailable.
- Client support window: a metadata schema change must not break older clients
  immediately; operators get one minor line to upgrade. When minor line 0.N
  changes the schema or volume state, clients of the previous minor line
  0.(N-1).x keep working for all of 0.N. From 0.(N+1) on, support for 0.(N-1).x
  may be dropped. Example: a change in 0.4 keeps 0.3.x clients working; 0.5 or
  0.6 may refuse them. Patch releases within one minor line must interoperate
  on shared volumes. For the 0.2 line the window starts at 0.2.5: 0.3 supports
  0.2.5+ clients, never 0.2.0–0.2.4.
- **Forward upgrades are required.** A release is blocked if any supported
  existing client cannot upgrade successfully to it. Throughout a rolling
  upgrade, supported peers that have not yet upgraded must be able to stay
  mounted, remount, read, write and delete on the same volume.
- **Client rollback is best effort.** Once a client has upgraded, inability
  to return it to an earlier binary does not by itself block the release.
  Make only small, practical, low-risk fixes for downgrade support. Defer
  larger work.
- **Data integrity is required in both directions.** Upgrades and rollback
  attempts must preserve metadata and payload correctness and protect all
  user data, including unpublished local writes. If a downgrade cannot
  proceed safely, it must stop without altering that data.
- A supported older client may lose access to new features, but it must still
  mount, read (lookup, readdir, stat, read), write (create, write, truncate,
  rename) and delete (unlink, rmdir) as a full read-write client. A change that
  would make a supported client read-only or incompatible for these operations
  must not ship, or must stay behind an operator-activated feature that cannot
  be activated while such clients are within the window. Clients outside the
  window, and everything before 0.2.5, get no guarantee.
- Test only what this window needs. Do not build or test compatibility paths
  for releases outside it, or for hypothetical multi-format states that no
  supported release produces.
- 0.2.x volumes join the baseline only through `studiofs mupdate`. Format 5
  (0.2.0–0.2.2) and format 6 (0.2.3–0.2.4) chain to format 7
  ([downgrade fence](https://linear.app/valandreev/issue/SFS-1132)). That bump fences
  every older 0.2.x writer, because their publication predicate compares
  against the old format number. Interop with them is out of scope.
- Writer fencing reuses the existing publication predicate and adds a
  PostgreSQL trigger keyed on a session GUC
  ([publication fence](https://linear.app/valandreev/issue/SFS-1014)). A GUC is a
  per-session PostgreSQL setting set with `set_config`. Separate PostgreSQL
  roles are out of scope.
- The [0.3.0 rolling upgrade](#030-rolling-upgrade) applies within each
  backend's support window. Moving a volume between backends is a separate
  [offline transfer](user-guide/en/33-valkey-a-metadata-server-without-postgresql.md#moving-a-volume-between-postgresql-and-valkey).
- 0.2.7 (Redis-compatible metadata backend) is the first real successor of
  0.2.5. Version identities, evaluator inputs, volume policy, sessions and
  fencing are defined backend-neutrally in ADR 0018. PostgreSQL is the only
  adapter in 0.2.5.
- Compression shipped in 0.2.4 and is part of the 0.2.5 baseline. It is not a
  separate capability
  ([ADR 0015](adr/0015-adaptive-zstd-payload-compression.md)).

## Key finding: one number, many meanings

`CURRENT_FORMAT_VERSION` (`crates/studiofs-meta/src/schema.rs:46`, value 6) is
documented as "on-disk metadata and PostgreSQL sync format version". The same
number gates the local redb header, the shared `FormatInfo`, the
`metadata_state.metadata_format_version` column, the bootstrap checkpoint
descriptor, and the publication predicate. Every check is an exact equality:

- `decode_format_info` (`crates/studiofs-meta/src/lib.rs:93`) rejects any
  `format_version` other than the current one (`crates/studiofs-meta/src/lib.rs:96`).
- The in-memory and PostgreSQL checks also required equality. Their current
  counterparts are [`ensure_supported_format_version` and `check_pg_volume_format`](../crates/studiofs-meta/src/lib.rs).
- The bootstrap checkpoint descriptor repeats the check
  (`crates/studiofs-meta/src/engine.rs:141`).
- Publication bumps `metadata_state.version` only when
  `metadata_format_version` still equals the writer's value
  (`crates/studiofs-meta/src/pg_engine/sql.rs:56`).

So a harmless additive change, such as a new optional table, must either reuse
format 6 (and be invisible to older readers) or bump the number (and lock out
every older reader and writer at once). The rest of this page splits that
number into separate identities. The version module implemented the split in code
(`crates/studiofs-meta/src/version.rs`) without changing any value; see
"Version-bump rules" below. The line references in this audit describe `main`
before that change.

## Boundary audit

Each subsection covers one persisted boundary. "Successor" means any release
that declares support for 0.2.5 (the compiled test successor of
[successor build](https://linear.app/valandreev/issue/SFS-1131), and 0.2.7).

### 1. FormatInfo (shared volume header)

- Location: JSON in redb `SETTINGS_TABLE["format"]` and in
  `metadata_state.format_info` (`crates/studiofs-meta/src/pg_engine/schema.rs:89`).
  Type: `FormatInfo` (`crates/studiofs-meta/src/schema.rs:1574`).
- Version field: `format_version`, value 6.
- Reader strictness: `FormatInfo`, `MetadataConfig` and `PostgresConfig` use
  `deny_unknown_fields` (`crates/studiofs-meta/src/schema.rs:1573`,
  `crates/studiofs-meta/src/schema.rs:1821`,
  `crates/studiofs-meta/src/schema.rs:1836`). `decode_format_info` checks the
  version first, then the full shape. A wrong version is the typed
  `UnsupportedFormatVersion`; an unknown field or an unknown
  `MetadataBackend` variant (`crates/studiofs-meta/src/schema.rs:1779`) becomes
  the generic `MetaError::Serialization` (`crates/studiofs-meta/src/lib.rs:103`).
  The bootstrap descriptor turns that into `InvalidCheckpointDescriptor`
  (`crates/studiofs-meta/src/engine.rs:162`), which the client lifecycle maps to
  `InvalidCheckpoint` rather than an upgrade message
  (`crates/studiofs-meta/src/engine.rs:964`).
- Writers: `studiofs init` (`crates/studiofs/src/cli/init.rs:585`),
  `studiofs umeta` (S3 connection fields), `studiofs mupdate`
  (`crates/studiofs-meta/src/pg_engine/format_upgrade.rs:58`), dump/load.
- Successor may change additively: nothing in the JSON shape without a new
  required capability, because `deny_unknown_fields` is deliberate. New
  per-volume policy belongs in the volume policy record (ADR 0018), not here.
- Incompatible: any new field, new backend variant, or identity change.
- Fail-closed outcome required: typed `UpgradeRequired` naming the field or
  variant, never `Serialization`. Owner:
  [version identities](https://linear.app/valandreev/issue/SFS-1003).

### 2. Local redb metadata

- Location: per-volume `<name>.db`; header in `SETTINGS_TABLE["format"]`.
- Version field: none of its own. The redb layout is versioned by
  `FormatInfo.format_version`, read through
  `read_format_info_from_read_txn`
  (`crates/studiofs-meta/src/redb_engine/format.rs:70`), which calls
  `decode_format_info` (`crates/studiofs-meta/src/redb_engine/format.rs:82`).
- Reader strictness: exact equality. `format_info_for_upgrade` is the only path
  that accepts format 5 or 6 (`crates/studiofs-meta/src/redb_engine/format.rs:20`),
  and `upgrade_local_format5` rewrites only the header after the shared
  authority is upgraded (`crates/studiofs-meta/src/redb_engine/format.rs:33`).
  A cache whose header is still at format 5 keeps serving local writes but
  blocks settings events and checkpoint export (test evidence:
  `crates/studiofs-meta/src/redb_engine/volume_settings.rs:139`).
- Writers: the mounted engine, `discover`, `mupdate`, snapshot materialization.
- Successor may change additively: new tables that an older binary never
  opens, if the local format identity records them as optional.
  `PENDING_BASE_REPLACEMENT_TABLE` (`pending_base_replacement`, `u64 -> u64`) is an optional local-only table opened alongside the other tables;
  0.2.5 and 0.2.6 binaries ignore it and publish the local journal's tag 8
  records on reconnect.
- Incompatible: changing an existing table's key or value encoding.
- Fail-closed outcome: typed `LocalUpgradeRequired` before any write
  transaction; the cache is never reset. Owner:
  [version identities](https://linear.app/valandreev/issue/SFS-1003) (identity split) and
  [local formats](https://linear.app/valandreev/issue/SFS-1012) (crash-safe local
  migration).

### 3. PostgreSQL schema and DDL

- Location: `studiofs_pg_schema_sql`
  (`crates/studiofs-meta/src/pg_engine/schema.rs:13`), applied as one batch by
  `ensure_studiofs_pg_schema` (`crates/studiofs-meta/src/pg_engine/schema.rs:935`).
- Version field: only the `payload_gc` component in
  `studiofs_schema_components`
  (`crates/studiofs-meta/src/pg_engine/schema.rs:903`), value
  `PAYLOAD_GC_SCHEMA_VERSION = 2`
  (`crates/studiofs-meta/src/pg_engine/schema.rs:922`). The marker insert is the
  last statement and never moves backwards
  (`crates/studiofs-meta/src/pg_engine/schema.rs:912`).
- Reader strictness: mount startup runs `validate_postgres_schema`
  (`crates/studiofs-meta/src/pg_engine/startup_schema.rs`) per component, not
  against one global list of tables. `MOUNT_COMPONENTS` names the components
  a mount uses and the objects it touches:
  - `core`: the bootstrap, replay, publication, checkpoint and file-lock
    tables, `trash_entry_authority` and `trash_publication_receipts` for
    retained-entry publication and recovery, `snapshot_catalog` and
    `snapshot_source_checkpoints` (event log prune floor), and the
    `metadata_state` checkpoint, prune and `write_requirement` columns.
  - `payload_gc`: the payload upload and reachability ledger that publication
    writes.
  - `event_publication_fence`: the mirrored `metadata_state.publication_epoch`
    and the three triggers that initialize the epoch, synchronize policy changes,
    and fence inserts into `event_log`. A missing trigger or one disabled for
    ordinary writes requires schema repair before the mount can start.

  Each component's `studiofs_schema_components` row must exist and be at least
  its `min_supported`. A newer version or an unknown component is additive for
  a mount and is accepted. A missing object refuses the mount as
  `schema_component_outdated` naming the object, even under a newer version.
  If an object is missing and its recorded component is newer than the
  running binary, use a binary that supports that version or newer when
  running `studiofs mupdate --repair-schema`.
  A missing registry or row refuses the mount as `schema_component_missing`. These
  refusals reuse the `compat::ReasonCode` codes and actions and are permanent
  `Storage` errors. Only an unreachable PostgreSQL or a bounded timeout falls
  back to local-first startup; a rejected probe statement fails startup.
  Optional-feature tables are not checked at mount: snapshot creation jobs and
  leases, cleanup and mount leases, policies, artifacts and attempts, and
  Janitor sweep checkpoints. A missing one fails only that feature's
  statements. Snapshot ports still report this as a redacted retryable
  backend error. The Janitor requires `payload_gc` to equal exactly 2 and its
  guard triggers to be enabled
  (`crates/studiofs-meta/src/pg_engine/janitor.rs:430`).
- Writers: In the current implementation, DDL runs only from `init`
  (`crates/studiofs/src/cli/init.rs:322`, `crates/studiofs/src/cli/init.rs:420`),
  `load`
  (`crates/studiofs/src/cli/dump_load.rs:413`) and `mupdate`
  (`crates/studiofs/src/cli/mupdate.rs:43`). Mounts run no DDL in 0.3.0.
  The migration registry covers first-client additive expansion for later releases.
- Database-wide versus per-volume: DDL, functions and triggers are database
  wide; every volume in the database shares them. Format, policy and
  activation are per volume (`metadata_state` row). The DDL uses
  `CREATE OR REPLACE FUNCTION` for trigger bodies, for example
  `studiofs_fence_legacy_deletion_claim`
  (`crates/studiofs-meta/src/pg_engine/schema.rs:569`). An older binary's
  `init` or `load` into a database that a successor already expanded would
  replace the successor's function bodies. 0.2.5 must refuse DDL when any
  `studiofs_schema_components` row is newer than it knows.
- Successor may change additively: new tables, columns with defaults, indexes,
  and new component rows, when the declared capability marks them optional for
  0.2.5.
- Incompatible: dropping or retyping a column 0.2.5 reads, changing trigger
  semantics 0.2.5 relies on, or raising a component version 0.2.5 checks.
- Migration registry
  (`crates/studiofs-meta/src/pg_engine/migrations.rs`): `MIGRATIONS` lists
  numbered steps per component, each `additive`, `backfill` or `contract`.
  The `core` component's version 1 is the 0.2.5 baseline
  (`studiofs_pg_schema_sql`, checksum pinned by a unit test). It freezes at the
  0.2.5 release; until then 0.2.5 issues extend it (volume policy added the volume
  protocol policy), and a development database recorded with an older baseline
  checksum is reconciled by `studiofs mupdate`. Every schema change after the
  release is a new step, and `POSTGRES_CORE_SCHEMA` tracks the latest
  `core` version. Each `studiofs_schema_components` row also stores a SHA-256
  chained over the component's steps, and a recorded history that differs
  from the registry is refused as `RepairRequired`. A recorded version newer
  than the binary knows, or an unknown component, is refused as
  `UpgradeRequired` (`schema_component_newer`) before any DDL. Each step
  commits with its marker under the existing advisory lock (`902202603`).
  `init` and `load` apply only pending additive steps and run no DDL against
  a verified schema; a pending backfill or contract step makes them refuse
  with `SchemaMigrationPending`, and a baseline whose checksum differs makes
  them refuse with `RepairRequired`. `studiofs mupdate` (`--dry-run` reports
  only) applies every step in its own transaction and resumes after a
  failure. While nothing is recorded above the baseline, it reconciles a
  differing baseline, and `--repair-schema` re-applies a verified one to
  restore dropped objects. It runs no DDL against a verified schema
  otherwise. Neither path checks the shape of tables that already existed;
  that is startup validation. The test successor adds `core` 2, one additive table.
- Fail-closed outcome: typed `UpgradeRequired` (unknown required component) or
  `MaintenanceForbidden` (Janitor); no DDL from an older binary. Owner:
  [migration registry](https://linear.app/valandreev/issue/SFS-1005) (migration registry)
  and [startup validation](https://linear.app/valandreev/issue/SFS-1006)
  (capability-scoped validation). A missing PostgreSQL column reaches the
  capability evaluator only as `schema_component_missing` or
  `schema_component_outdated` for its component, produced by startup validation schema
  validation; the evaluator never inspects columns.

### 4. Shared metadata state and publication

- Location: `metadata_state` (`crates/studiofs-meta/src/pg_engine/schema.rs:70`)
  holds `metadata_format_version`, the serving checkpoint, and the publication
  counter.
- Version field: `metadata_format_version SMALLINT`, originally 6 and fixed
  at 7 after 0.2.5 adoption.
- Writer check: `BUMP_METADATA_VERSION`
  (`crates/studiofs-meta/src/pg_engine/sql.rs:51`) bumps only
  `WHERE vol = $1 AND metadata_format_version = $2`. Event publication passes
  `CURRENT_FORMAT_VERSION` (`crates/studiofs-meta/src/pg_engine/metadata_io.rs:601`,
  `crates/studiofs-meta/src/pg_engine/metadata_io.rs:644`) and, when no row
  matches, re-reads the format to report a typed error
  (`crates/studiofs-meta/src/pg_engine/metadata_io.rs:660`). Volume-settings
  writes use the same predicate, but through `query_one` and
  `classify_pg_error("order volume settings")`
  (`crates/studiofs-meta/src/pg_engine/volume_settings.rs:339`), so a format
  mismatch there surfaces as a generic PostgreSQL error, not the typed
  `UnsupportedFormatVersion` that event publication reports
  (`crates/studiofs-meta/src/pg_engine/metadata_io.rs:671`).
- `metadata_format_version` is also the read gate: the checkpoint descriptor
  (`crates/studiofs-meta/src/engine.rs:141`),
  [`check_pg_volume_format`](../crates/studiofs-meta/src/lib.rs) and the Janitor
  (`crates/studiofs-meta/src/pg_engine/janitor.rs:571`) require exact
  equality. Raising it would lock out 0.2.5 readers, so a successor must not
  raise it at Activate. From format 7 on it stays fixed (ADR 0018).
- Policy: `volume_protocol` stores the required capabilities,
  feature states, checkpoint format and state schema, and policy epoch.
  Provisioning writes the baseline policy with checkpoint format 4 and
  schema 1. Schema reconciliation creates the shared tables. A legacy
  format 5 or 6 volume receives its policy during explicit format adoption. When `load` replaces an existing metadata state, it preserves the
  target policy and write requirement.
- Write requirement: `metadata_state.write_requirement SMALLINT`,
  value 1 (`SHARED_WRITE_REQUIREMENT`). `BUMP_METADATA_VERSION` also requires
  `write_requirement <= $4`, where `$4` is the publisher's
  `SHARED_WRITE_REQUIREMENT.current`. Event and volume-settings publication
  both reread the two gates when no row matches and report
  `UnsupportedFormatVersion` or `UpgradeRequired`
  (`write_requirement_newer`) instead of a generic PostgreSQL error
  (`crates/studiofs-meta/src/pg_engine/volume_protocol.rs`).
- Successor may change: Activate raises the write requirement, which fences 0.2.5 writers and
  leaves 0.2.5 readers working when the capability is read-compatible. The
  check runs inside the publication transaction, so a writer that reconnects
  is re-checked on its next publication.
- Fail-closed outcome: publication returns `UpgradeRequired`; the local
  journal is kept as unpublished local work. Owner:
  [volume policy](https://linear.app/valandreev/issue/SFS-1007) (per-volume
  requirements) and [publication fence](https://linear.app/valandreev/issue/SFS-1014)
  (trigger).

### 5. Events and event tags

- Location: `event_log.event_type` and `event_log.event_payload`
  (`crates/studiofs-meta/src/pg_engine/schema.rs:51`); local journal in redb.
- Envelope: seven magic bytes `SFS-EVT`, one wire version byte, one kind tag
  byte, then the exact postcard payload for that tag. The reader and writer
  both support wire version 1. The reader also accepts the baseline's
  untagged postcard ordinals 0 through 14.
- The append-only registry in `crates/studiofs-meta/src/events.rs` binds
  each tag to its payload and PostgreSQL kind. Tag 18 is journal-only.
  Retired snapshot tags 16 and 17 are permanently reserved.
- A new kind, field layout, or apply meaning requires a new tag, exact byte
  fixtures, a required read capability, and a defined rollback policy.
  Settings show the tag-per-version pattern. Tag 19 carries revision and
  trash, tag 20 adds quota, and tag 21 adds compression. The writer selects
  the oldest tag that preserves the requested policy.
- Unknown tagged wire versions, tags, and PostgreSQL kinds return
  `UpgradeRequired` with `UnsupportedEventReason`. An unknown ordinal in the
  frozen untagged format, a known PostgreSQL kind that disagrees with the
  tag, malformed or truncated bytes, and trailing payload bytes return
  `Serialization`.
  Replay decodes the complete page before opening the local apply
  transaction, so the durable cursor cannot cross a refused event. Snapshot
  reconstruction reports unsupported events as a permanent upgrade requirement.
- The compiled test successor reads tag 22 (`set_user_xattr`), an
  unconditional xattr assignment with a name relative to `user.`. The
  ordinary encoder in both builds emits tag 10 for the equivalent mutation.
  Publishing a successor tag requires an activated capability and the
  encoding selection from [event compatibility](https://linear.app/valandreev/issue/SFS-1010).
- Tag 23 `replace_regular_file_base_slices` carries the tag 8
  payload, but every peer applies it as a complete publication: the whole
  published base graph is replaced, and holes and tombstones read as zeros
  instead of keeping the receiver's data. The protected-base merge still keeps
  newer local authority state. Its read capability
  `event.replace_regular_file_base_slices.v1` is optional. The baseline policy
  does not list it, so new volumes stay mountable by 0.2.5 and 0.2.6 clients.
  While PostgreSQL clients on 0.2.5 are supported, 0.3.x refuses to migrate
  this feature regardless of live sessions or `--accept-offline-clients`,
  and volumes already activated keep working.
  Only the losing retained-restore rebase marks an inode for replacement (in
  the optional local `pending_base_replacement` table). The local journal
  always stores `PublishRegularFileBaseSlices` (tag 8) and binds the marker
  to that record's journal sequence. At publication, the coordinator upgrades
  only that bound record to tag 23 while the session policy's `read` set
  holds the capability; otherwise it sends the journaled tag 8 record as-is,
  which has the same payload and kind length, so publication is never refused
  and the journal never gets stuck. Both outcomes clear the marker once the
  record's publication is acknowledged. Because tag 23 never sits in the
  local redb journal, reopening the same cache with a 0.2.5 or 0.2.6 binary
  before publication decodes and publishes the tag 8 record on reconnect.
  Under tag 8, peers keep today's partial merge, so a peer with data in the
  publisher's holes keeps it.
  - Accepted limitation (no protocol change): if activation lands between a
    lost response for a tag 8 publication and its retry, the retry is sent as
    tag 23 but carries the same retained-publication digest, which is computed
    from the tag 8 events. The server deduplicates it against the tag 8
    receipt, so the stored batch stays tag 8 and that one replacement degrades
    to the pre-activation partial merge, the same as an inactive volume. Nothing
    sticks: the deduplicated response is a normal success, and the marker clears
    when replay acknowledges the bound sequence. Pinned by
    `base_replacement_retry_deduplicated_after_activation_stays_tag8_and_clears_marker`.
  - Activation uses the feature cutover (`expand`, `migrate`,
    `activate --role read`). From `migrate` on, 0.2.5 and 0.2.6 readers are refused
    with `event_kind_unknown`, because unknown `event.` names are never
    ignorable. Keep this feature out of `migrate` on PostgreSQL throughout
    0.3.x, even if no such reader has a live lease.
  - Rollback: one `deactivate` from `required` lands on `compatible`, not
    `available`, and removes the capability from `read`; new publications
    then go out as tag 8. Because `compatible` capabilities stay in the
    policy's feature set and the evaluator still rejects unknown `event.*`
    capabilities even when optional, 0.2.5 and 0.2.6 readers remain fenced
    until a second `deactivate` moves the feature from `compatible` to
    `available` and a serving checkpoint is taken after the last tag 23 row.
    Tag 23 rows that were already persisted in PostgreSQL stay in the log;
    0.2.5 and 0.2.6 readers decode them as `UpgradeRequired` (unknown tag),
    so downgrade of replay across that history is unsupported.
- Publication negotiation: the registry names each tag's read
  capability. The publisher validates its session against the policy epoch
  and checks every event's oldest faithful tag against the policy `read`
  set. A missing capability returns
  `VolumeProtocolRejected(EventNotRepresentable)` before any write and the
  local journal stays pending. Online settings changes apply the same check.
- Publication fencing: the backend must check the authorized
  writer's epoch atomically with the metadata head advance and the full
  event batch append. A newer epoch or stale session leaves the head and
  event log unchanged. A future Redis backend must enforce the same contract.
- PostgreSQL mirrors the policy epoch on the `metadata_state` row so the
  version-bump predicate checks the epoch alongside the write requirement
  and format, including when the update waits for a concurrent activation.
  The event insert trigger checks the live volume session using transaction-local
  `studiofs.session_id`, `studiofs.policy_epoch`, and
  `studiofs.session_fencing_token`. It applies to format 7 and later or when
  a volume has a policy. Format 5 and 6 volumes without a policy remain
  writable by their existing clients in the same database. The trigger
  rejects outdated clients that omit the stamp. An operator issuing SQL
  with a forged valid stamp can bypass it, and a hand-written
  `UPDATE metadata_state` that advances the head without appending events
  is not fenced. Separate PostgreSQL roles are outside the scope of this
  fence.

### 6. Serving checkpoints

- The coordinator always writes the 0.2.5 format 4, schema 1 checkpoint to
  `metadata_state.snapshot`, with its SHA-256 and publication generation.
  The additive `checkpoint_encodings` migration adds
  `serving_checkpoint_encodings`, keyed by volume, byte format, state schema
  and checkpoint cut. `snapshot_source_checkpoints` retains separate copies
  for historical snapshot reconstruction.
- The `test-successor` build also publishes format 5, schema 1 in the same
  fenced lease transaction from the same redb read view. Its `SFS-CHK`
  envelope contains the encoding identities, volume ID and cut. Its SHA-256
  covers the entire envelope. Publication reclaims older copies of that
  format and schema after the replacement becomes available.
- Bootstrap observes the remote head, durable prune floor and the selected
  published checkpoint in one PostgreSQL statement. It chooses the newest
  compatible cut and prefers the newer encoding on a tie. Every supported
  client can decode the baseline slot, which remains the prune anchor.
  Retained snapshot sources can further limit pruning. Replay rechecks the
  floor under its shared advisory lock before fetching a page.
- Formats 1–4 use strict untagged postcard decoding with a bounded suffix.
  Tagged formats dispatch by explicit format and schema. The reader checks
  the declared range, descriptor identity and checksum before import. An
  unsupported encoding returns `UnsupportedCheckpointEncoding`. Bootstrap
  returns `NeedCompatibleCheckpoint` when it has no compatible cut covering
  the retained event range.

### 7. VolumeSettings

- Location: redb settings, checkpoint suffix, and settings events (tags 19–21).
  Type: `VolumeSettings` (`crates/studiofs-meta/src/trash.rs:209`).
- Fields: `revision`, `trash`, `logical_quota_bytes`, and `compression`
  (`crates/studiofs-meta/src/trash.rs:220`), a `CompressionPolicy` of mode
  `off` or `zstd` with level 1–19 (`crates/studiofs-meta/src/trash.rs:105`).
- Stored settings JSON rejects unknown fields in the settings object, trash
  policy, and compression policy. An unknown field or enum variant returns
  `UpgradeRequired` on CLI reads and before a compare-and-set can rewrite
  the record.
  Historical missing quota and compression fields still use their defaults.
  Quota-enabled records retain the `quota_v1_revision` spelling.
- Writers: `studiofs volume` settings commands through `compare_and_set_*`,
  which use the publication predicate
  (`crates/studiofs-meta/src/pg_engine/volume_settings.rs:336`).
- Successor may change additively: new settings only through a new event tag
  and a new checkpoint suffix, gated by a required capability.
- Fail-closed outcome: a 0.2.5 binary must refuse to rewrite settings it
  cannot represent (`UpgradeRequired`), never drop a field. Owner:
  [event codec](https://linear.app/valandreev/issue/SFS-1009).

### 8. Remote payload objects (STFS inside SFEC)

- Location: S3 objects under the volume data prefix.
- STFS: magic `STFS` (`crates/studiofs-data/src/object.rs:23`), version 2 for
  raw payloads and version 3 for zstd chunks with a seek table
  (`crates/studiofs-data/src/object.rs:26`,
  `crates/studiofs-data/src/object.rs:29`). The reader rejects
  `version > 3` with the typed `UnsupportedVersion`
  (`crates/studiofs-data/src/object.rs:325`) and an unknown codec byte with
  `UnsupportedCodec` (`crates/studiofs-data/src/object.rs:160`).
- SFEC: magic `SFEC`, version 1 (`crates/studiofs-data/src/envelope.rs:15`),
  no flags supported (`crates/studiofs-data/src/envelope.rs:28`). The frame
  size is written per object: 64 KiB for STFS v3 and 1 MiB for v2
  (`crates/studiofs-data/src/envelope.rs:18`,
  `crates/studiofs-data/src/envelope.rs:21`). The reader accepts only
  those two sizes (`crates/studiofs-data/src/envelope.rs:580`).
- Key material: `volume_crypto_keys`
  (`crates/studiofs-meta/src/pg_engine/schema.rs:33`) and
  `EncryptionConfig.format_version` (`crates/studiofs-meta/src/schema.rs:48`),
  checked for equality (`crates/studiofs-meta/src/schema.rs:1739`).
- Baseline fixture: `STFS_V3_BASELINE_FIXTURE`
  (`crates/studiofs-data/src/object.rs:2358`, bytes in
  `crates/studiofs-data/tests/fixtures/stfs-v3-mixed.bin`), reused in
  `crates/studiofs-data/src/compression.rs:972`,
  `crates/studiofs-data/src/store.rs:1991` and
  `crates/studiofs-vfs/src/fetch.rs:2476`.
- Successor may change additively: a new codec id or a new STFS/SFEC version,
  written only after the volume activates the capability that requires it.
  The baseline write capability set includes STFS v2/v3 and SFEC v1.
  The successor fixture adds only an event read capability. Future payload
  encoders require their own write capability and activation before use.
  Objects are immutable and never rewritten.
- Fail-closed outcome: typed read error for that object only; the payload is
  never cached and the read returns `EIO`. Writers never emit a format the
  volume has not activated. Owner:
  [event codec](https://linear.app/valandreev/issue/SFS-1009) (capability gating
  of writes) and [fixture capture](https://linear.app/valandreev/issue/SFS-1002)
  (fixtures).

### 9. Local payload index

- Location: cache redb behind `crates/studiofs-cache/src/payload_index.rs`;
  holds dirty and upload state of unpublished payloads.
- Version fields: index format 2 and entry encoding 3
  (`crates/studiofs-cache/src/payload_index.rs:24`,
  `crates/studiofs-cache/src/payload_index.rs:27`), stored in the
  `index_format_version` counter (`crates/studiofs-cache/src/payload_index.rs:36`).
- Reader strictness: format 1 is upgraded in place to 2 on open; any other
  value is the typed `UnsupportedFormat`
  (`crates/studiofs-cache/src/payload_index.rs:1295`). A missing counter in a
  non-empty index and an unknown entry encoding are reported as `Corruption`
  (`crates/studiofs-cache/src/payload_index.rs:1306`,
  `crates/studiofs-cache/src/payload_index.rs:1790`). `Corruption` is the wrong
  class for a newer encoding: it must never trigger repair or eviction of
  unpublished data.
- Successor may change additively: a new entry encoding only after a crash-safe
  local migration that 0.2.5 can refuse cleanly.
- Fail-closed outcome: typed `LocalUpgradeRequired` before the mount serves;
  dirty entries are left untouched. Owner:
  [local formats](https://linear.app/valandreev/issue/SFS-1012).

### 10. Snapshot artifacts

- Location: immutable metadata artifacts in S3, cataloged in
  `snapshot_artifacts`.
- Version fields: `SNAPSHOT_ARTIFACT_FORMAT_VERSION = 1` and
  `SNAPSHOT_ARTIFACT_SCHEMA_VERSION = 1`
  (`crates/studiofs-vfs/src/snapshot_worker.rs:37`).
- Reader strictness: snapshot mount rejects any other value with the typed
  permanent error `unsupported_artifact_version`
  (`crates/studiofs-vfs/src/snapshot_mount.rs:386`). The artifact also embeds
  `FormatInfo`, checked by `open_read_only_snapshot_meta`
  (`crates/studiofs-meta/src/lib.rs:140`).
- Successor may change: a new artifact version for new snapshots. Old artifacts
  stay readable by the release that wrote them.
- Fail-closed outcome: the 0.2.5 binary refuses to mount, delete, or
  re-verify an artifact it cannot decode; cleanup of such artifacts is a
  maintenance capability. Owner:
  [dump compatibility](https://linear.app/valandreev/issue/SFS-1013) and
  [maintenance capabilities](https://linear.app/valandreev/issue/SFS-1016).

### 11. Dump and load

Dump and load cover only volumes and dumps created by StudioFS 0.2.5 and later.

Back up first. Take a dump before you upgrade shared metadata or restore a
volume. Stop all clients and janitors before you replace an existing volume.
Keep a copy of the original metadata server and the referenced object-store
data until you have verified the restored volume. Keep the dump private: it
contains volume connection and storage settings.

A dump is portable between the PostgreSQL and the Redis-compatible backend
(volume import). `studiofs dump` writes version 6 JSON:

| Field | Version 5 (0.2.5, 0.2.6) | Version 6 |
|---|---|---|
| `dump_version` | `5` | `6` |
| `manifest.source_backend` | absent; always PostgreSQL | `"postgres"` or `"redis_compatible"` |
| `manifest.schema_revisions` | PostgreSQL migration ledger | registry of `source_backend`: the PostgreSQL migration ledger, or the Redis layout components (`P:{global}:layout`) |
| `metadata_state_snapshot`, `metadata_state_checkpoint_sha256`, `metadata_state_format_info`, `event_log[].event_payload` | JSON integer arrays | standard base64 strings |

Every other field keeps its version 5 meaning. Counters carry the next value to
issue (the PostgreSQL meaning); a Redis dump converts its last-issued counters.
The dump carries exactly one checkpoint: the published baseline (`4:1`)
checkpoint, plus the event tail after it. Alternate checkpoint encodings are
per-format caches that the checkpoint coordinator republishes, so the dump
leaves them out. The manifest also records the volume protocol policy, the
format and schema of that checkpoint, the event encodings in the tail, and the
source redb layout revision. If the baseline checkpoint is not published yet,
`dump` refuses and asks you to mount the volume read-write until the
coordinator publishes one.

PostgreSQL reads the dump from one read snapshot. Redis has no multi-key read
snapshot: the dump pins the head and the checkpoint, pages the tail, then
re-reads the head and fails if a writer moved it. `dump` refuses before it
reads anything while the volume has a live client session, and while it has
Snapshot v2 catalog entries unless `--allow-snapshots` is given. A dump never
carries snapshots; with `--allow-snapshots`, keep the destination Janitor
stopped while the old backend's snapshots still pin S3 objects.

`studiofs load --meta <url>` validates the whole manifest and its payload
before it writes anything:

- A dump older than version 5 comes from StudioFS 0.2.4 or earlier and is
  refused. Load it with the 0.2.4 binary, then use a current binary to run `studiofs mupdate`, then dump
  again with StudioFS 0.2.5 or later.
- A version 5 dump is read as a PostgreSQL dump with integer-array byte fields.
  StudioFS 0.2.5 and 0.2.6 refuse a version 6 dump as newer.
- If any recorded version is newer than this binary supports, load refuses,
  names the component, and asks you to upgrade studiofs.
- The scheme of `--meta` selects the target backend (`postgres://`,
  `redis://`, `rediss://`). Load rebinds the dumped format to it: backend,
  target URL, target volume ID and, for Redis, the default key prefix. The
  other backend's binding is cleared. Volume name, UUID, block size, data
  prefix, object-store settings and encryption key stay as dumped.
- PostgreSQL: the migration registry prepares the target schema. The
  volume, policy, checkpoint, and replay tail are then published in one
  transaction, so a failed load publishes nothing and can be retried. A
  committed schema migration can remain after a failed load.
- Redis: load refuses a target that already has a volume with the dumped name
  or UUID. It creates a new volume, installs the policy, allocator counters,
  head and tail, seeds trash authority and the current object references the
  Janitor protects, and publishes the checkpoint last. It holds a renewed admin
  session throughout. A failed load leaves an unpublished volume that no client
  can discover; a rerun reclaims it once it is five minutes old and its session
  has expired.
- PostgreSQL: the restored volume has no `snapshot_reachability_bootstrap` row,
  so its Janitor refuses to run until a client that caught up to the head has
  seeded the current references, as for any volume.
- Object data stays in place.

Snapshot mounts check their artifact format and schema independently of the
serving checkpoint used for live mounts.

### 12. Janitor and GC state

- Location: `snapshot_payload_upload_objects`, `snapshot_payload_gc_candidates`,
  `snapshot_payload_sweep_checkpoints`, `snapshot_payload_upload_watermarks`
  (`crates/studiofs-meta/src/pg_engine/schema.rs:543` onward), versioned as the
  `payload_gc` component.
- Existing fences: `fence_maintenance` locks `metadata_state`, checks the
  volume policy and sets the transaction-local maintenance epoch and capability
  GUCs before destructive SQL. PostgreSQL checks them on payload deletion
  claims, snapshot cleanup lease acquisition and renewal, replay and serving
  checkpoint deletes, and replay floor advances. The newly guarded operations
  accept pre-fence workers under the baseline maintenance policy. An expanded
  maintenance requirement fences those workers for that volume. The guards
  leave foreground mount, read, write and delete behavior for in-window
  clients governed by their existing policies. CLI and mounted Janitors require
  the recorded `payload_gc` component version and enabled deletion guards.
- A change to required maintenance capabilities returns a retryable policy
  refusal while a Janitor holds the per-volume lock or a snapshot cleanup or
  payload deletion lease remains live. Expired leases and owners without a
  live lease permit activation. The epoch fence applies when work is claimed
  or renewed. A cancelled or timed-out S3 DELETE sent before activation can
  still reach the object store afterward because the request can outlive its
  lease. Its target was proven unreachable under the old policy. Compatible
  checkpoint publication can retain superseded encodings until an authorized
  worker can prune them.
- Successor may change: raise `payload_gc`, which fences 0.2.5 Janitors through
  the exact-version probe. That is fail-closed but blocks GC on every volume in
  the database until all Janitors are upgraded.
- Fail-closed outcome: `MaintenanceForbidden` on a new claim or renewal
  under incompatible policy. Owner:
  [maintenance capabilities](https://linear.app/valandreev/issue/SFS-1016).

## Existing mechanisms to extend, not duplicate

Later issues must build on these instead of adding parallel mechanisms:

| Mechanism | Source | Extend in |
|---|---|---|
| `studiofs_schema_components` with monotonic marker | `crates/studiofs-meta/src/pg_engine/schema.rs:903` | migration registry, startup validation |
| `studiofs mupdate` (format 5→6→7 or 6→7) | `crates/studiofs/src/cli/mupdate.rs`, `crates/studiofs-meta/src/pg_engine/format_upgrade.rs` | downgrade fence |
| `BUMP_METADATA_VERSION` format and write-requirement predicates on publication | `crates/studiofs-meta/src/pg_engine/sql.rs:51` | publication fence |
| Per-volume policy record `volume_protocol` with epoch, audit history and `check_update` transition rules | `crates/studiofs-meta/src/volume_protocol.rs`, `crates/studiofs-meta/src/pg_engine/volume_protocol.rs` | session leases, publication epoch, feature activation, downgrade fence |
| `studiofs_fence_legacy_deletion_claim` trigger with `studiofs.deletion_format` GUC | `crates/studiofs-meta/src/pg_engine/schema.rs:569`, `crates/studiofs-meta/src/pg_engine/janitor.rs:1089` | publication fence, maintenance capabilities |
| `bootstrap_checkpoint_leases` (server-clock expiry, fencing token) | `crates/studiofs-meta/src/pg_engine/schema.rs:158`, `crates/studiofs-meta/src/pg_engine/sql.rs:158` | session leases, checkpoint format |
| VolumeSettings tag-per-version events (19, 20, 21) | `crates/studiofs-meta/src/events.rs:25` | event codec |
| `STFS_V3_BASELINE_FIXTURE` | `crates/studiofs-data/src/object.rs:2358` | fixture capture |

## Multi-volume databases

PostgreSQL DDL is database-wide; format, policy and activation are per volume.
The following operations need every volume in the database to agree, because
they change shared objects:

- Expand that installs or replaces a trigger or function, because the body
  applies to every volume's rows. The trigger body must branch on per-volume
  state (as `studiofs_fence_legacy_deletion_claim` does with
  `metadata_format_version >= 6`). The registered `format_fences` migration
  adds triggers under names the 0.2.x DDL never touches, so an
  older `init` cannot replace them. `studiofs_deletion_claim_volume_format_fence`
  compares the actor's `studiofs.deletion_volume_format` with the format of a
  volume at format 7 or later, so a 0.2.4 Janitor, which sets only
  `studiofs.deletion_format = '6'`, loses deletion admission there.
  `studiofs_adopted_format_downgrade_fence` refuses writing a format below 7
  for a volume that has a `volume_protocol` row, so an older `load` cannot
  restore a format-6 row over an adopted volume.
- Contract (dropping a table, column or trigger body branch), which requires
  that no volume in the database still needs it.
- Raising a database-wide component version that older Janitors check exactly
  (`payload_gc`).

Activate, policy epoch changes and per-volume format bumps are per volume and
need agreement only among that volume's clients.

## Baseline obligations

The 0.2.5 binary cannot be patched later. It must do the following itself so a
successor can fence it safely. "Current state" is what `main` does today.

| Obligation | Current state | Owner |
|---|---|---|
| Publication checks a per-volume field that a successor can raise at Activate, in the same UPDATE as the version bump. | Present: `BUMP_METADATA_VERSION` checks `write_requirement <= SHARED_WRITE_REQUIREMENT.current` beside the format predicate (`crates/studiofs-meta/src/pg_engine/sql.rs`); the read gate `metadata_format_version` is separate. | [volume policy](https://linear.app/valandreev/issue/SFS-1007) |
| A refused volume-settings publication reports a typed reason, like event publication. | Present: both paths call `refused_publication` (`crates/studiofs-meta/src/pg_engine/volume_protocol.rs`), which returns `UnsupportedFormatVersion` or `UpgradeRequired` (`write_requirement_newer`). | [volume policy](https://linear.app/valandreev/issue/SFS-1007) |
| Every publication stamps its session and policy epoch so the backend can reject stale writers. | Implemented. The PostgreSQL version-bump predicate checks the stamped epoch and the event insert trigger verifies the current session and fencing token. | [publication fence](https://linear.app/valandreev/issue/SFS-1014), [session leases](https://linear.app/valandreev/issue/SFS-1008) |
| Destructive maintenance sets a maintenance capability GUC before deleting. | Payload claims, snapshot cleanup and shared event/checkpoint pruning use the transaction-bound epoch and capability check. | [maintenance capabilities](https://linear.app/valandreev/issue/SFS-1016) |
| Unknown required capabilities fail closed with a typed reason. | Present in the pure evaluator: `compat::evaluate` refuses unknown required capabilities, unknown safety-critical optional ones, unknown events and payload formats with stable reason codes. Not wired into mount, replay or publication until the volume policy and enforcement land. | [capability evaluation](https://linear.app/valandreev/issue/SFS-1004) |
| Unknown event tags fail closed with a typed reason. | Present: replay preserves `UpgradeRequired` with `UnsupportedEventReason` and leaves the durable cursor at its last applied position. | [event codec](https://linear.app/valandreev/issue/SFS-1009) |
| Unknown checkpoint formats fail closed with a typed reason. | Tagged serving checkpoints and retained sources report unsupported format or schema separately from invalid bytes or a missing compatible cut. | [checkpoint format](https://linear.app/valandreev/issue/SFS-1011) |
| Unknown payload object formats fail closed with a typed reason. | Present: `UnsupportedVersion` and `UnsupportedCodec` (`crates/studiofs-data/src/object.rs:325`, `crates/studiofs-data/src/object.rs:160`); SFEC version and flags are strict. | [event codec](https://linear.app/valandreev/issue/SFS-1009) (write gating) |
| Unknown local formats fail closed with a typed reason. | Partial: payload index format is typed (`crates/studiofs-cache/src/payload_index.rs:1299`), entry encoding is `Corruption` (`crates/studiofs-cache/src/payload_index.rs:1790`); redb has no own identity. | [local formats](https://linear.app/valandreev/issue/SFS-1012), [version identities](https://linear.app/valandreev/issue/SFS-1003) |
| Additive PG objects are tolerated when declared capabilities allow it. | Present for mount startup: `validate_postgres_schema` checks only the components and objects used by the mount (`crates/studiofs-meta/src/pg_engine/startup_schema.rs`). DDL from `init`/`load`/`mupdate` goes through the migration registry, which refuses newer or unknown components before any DDL. | [startup validation](https://linear.app/valandreev/issue/SFS-1006) |
| Policy epoch is revalidated after reconnect. | Partial: the format and write-requirement predicates are re-evaluated in every publication transaction; the policy epoch exists (`volume_protocol.policy_epoch`) but no client caches or compares it yet. | [publication epoch](https://linear.app/valandreev/issue/SFS-1015), [volume policy](https://linear.app/valandreev/issue/SFS-1007) |
| Unknown `MetadataBackend` variant or unknown `FormatInfo` field fails closed with typed `UpgradeRequired`. | Present: `decode_format_info` returns `MetaError::UpgradeRequired` naming the field or variant, including nested configs, and the bootstrap descriptor keeps it instead of reporting an invalid checkpoint. | [version identities](https://linear.app/valandreev/issue/SFS-1003) |
| 0.2.x volumes adopt the baseline by `studiofs mupdate` to format 7. | Pending migrations run before policy initialization and the format bump. The stopped client then upgrades its local stores in place. | [downgrade fence](https://linear.app/valandreev/issue/SFS-1132) |

## Version and operation support matrix

| Release line | Shared-volume client support | Adoption and evidence |
|---|---|---|
| 0.2.5 | 0.2.5 clients are the first supported readers and writers. | Volumes from 0.2.0–0.2.4 must be adopted through 0.2.5. |
| Later 0.2.x | PostgreSQL from 0.2.5, Valkey from 0.2.7. | [0.2.8](release-notes/v0.2.8.md) is the latest published 0.2.x at planning. |
| 0.3.x | Keep every supported 0.2.x client on its backend read-write throughout 0.3.x. | Apply the rolling contract below to both existing and newly provisioned volumes. |
| 0.4.x and later | Each minor line protects the immediately preceding line when changing schema or volume state. | 0.4.x may drop support for 0.2.x. Each release defines and tests its supported migration source versions. |

### Forward verification for 0.3 patches

For each 0.3.P candidate with P greater than zero, the
[mounted release gate](tests.md#mounted-release-gate) upgrades the published
0.3.0 baseline and the immediately preceding stable patch 0.3.(P−1) to the
candidate. Run each distinct source once on PostgreSQL and once on Valkey,
the Redis-compatible server used for this gate. Keep a peer on the source
release mounted and writable while upgrading the other client's existing cache.

| Candidate | Required published sources |
|---|---|
| 0.3.1 | 0.3.0 |
| 0.3.2 | 0.3.0 and 0.3.1 |
| 0.3.3 | 0.3.0 and 0.3.2 |
| 0.3.4 | 0.3.0 and 0.3.3 |

A missing stable release, host archive or matching published SHA-256 blocks
verification. Never substitute a different patch. The initial 0.3.0 release
has its own [rolling upgrade procedure](#030-rolling-upgrade) below.

This selection leaves the [client support window](#scope-and-binding-decisions)
unchanged. A known failure to upgrade any supported client still blocks release.
A client downgrade alone is best effort and warrants only small, low-risk fixes.
Data integrity remains mandatory in both directions. Historical 0.2.x
migrations are separate manual checks. For 0.3.4 the owner runs the
[official 0.2.8 migration](tests.md#rolling-upgrade-and-encrypted-payloads)
once at final qualification, outside CI and the default forward gate.

### 0.3.0 rolling upgrade

The two supported rows work in both directions. Any subset of their clients
can share one volume, with a separate root and cache per concurrent mount. Existing
mounts keep working through expansion. A returning client can remount, replay,
read, create, overwrite, rename and delete, then publish to the same peers.

| Backend and source | Allowed clients together | Readable state before and after expansion | Upgrade and rollback |
|---|---|---|---|
| PostgreSQL format 7 from 0.2.5 | 0.2.5, 0.2.6, 0.2.7, 0.2.8 and 0.3.0 | Baseline checkpoint plus retained wire-1 tail, existing snapshots and encrypted payloads, including new writes by 0.3.0 | Roll directly from any listed 0.2.x. Roll the binary back to 0.2.8. |
| Valkey format 7 from 0.2.7 | 0.2.7, 0.2.8 and 0.3.0 | Same data and encodings, with the Valkey registry and matching library above | Same procedure and 0.2.8 rollback on the original prefix. |
| Valkey with 0.2.5 or 0.2.6 | Unsupported backend | `discover` rejects the unsupported `redis://` and `rediss://` schemes. Decoding Valkey `FormatInfo` returns `MetaError::UpgradeRequired` for the unknown `MetadataBackend` variant `redis_compatible`. | Install 0.2.8 before discovery. |
| PostgreSQL format 5 or 6 from 0.2.0–0.2.4 | No mixed operation | `volume_format_needs_migration` | Stop all mounts and Janitors, back up, then use **0.2.5** `studiofs upgrade myvolume --dry-run` and `studiofs upgrade myvolume` on each stopped cache [before remounting](user-guide/en/32-upgrades-and-version-compatibility.md#upgrading-a-volume-from-02x-to-025). Never return to a pre-0.2.5 writer. |

**First 0.3.0 client.** Replace the binary and remount on format 7.
The production registry has no rolling steps. Mount takes no migration
lock, creates no registry and runs no DDL.

**Later 0.3.x and 0.N updates.** When a safe, backward-compatible expansion
is pending, the first upgraded client applies it automatically at mount or
connect. Under coordination, recheck state and apply only missing steps
idempotently, including on retry after interruption. Supported older peers
must retain read/write access throughout and be able to remount after each commit.

On PostgreSQL, only a writable live mount that passed identity, schema and
read/write policy admission can expand the schema. Read-only mounts, snapshot
mounts, discovery, diagnostics and reconnect checks never expand it. Each
step needs both `MigrationPhase::Additive` and explicit rolling approval.
Historical baseline SQL includes backfills and constraint changes.
The mount rechecks migration history and checksums under the existing
[transaction advisory lock and migration ledger](../crates/studiofs-meta/src/pg_engine/migrations.rs).
On Valkey, hold the prefix layout lease and verify ownership at commit.
Every supported peer must tolerate the resulting layout and library.
Keep Valkey `P:{global}:layout` and the `studiofs_meta_v1` library frozen
while 0.2.7 or 0.2.8 is supported. Their `validate_layout_registry` checks
[fail closed](../crates/studiofs-meta/src/redis_engine/keyspace.rs) on unknown
components, increased component versions or a changed library checksum.
Keep [ADR 0020](adr/0020-redis-compatible-metadata-keyspace-and-protocol.md)
validation intact. Block the new client on uncertain state.

Keep format 7, the baseline write requirement, checkpoint and replay tail.
Never expose unsupported optional entries or writable placeholders to old
clients. Leave a feature inactive if any phase would change their view or
authority, even with no active old sessions. In particular, keep tag 8 on
baseline volumes and never enable [tag 23](#5-events-and-event-tags) as a
side effect of upgrading. No automatic rewrite of local stores, shared data,
events, snapshots or S3 objects is allowed.

**Offline and stale clients.** An expired lease says nothing about unsent
work. A running mount may continue local I/O during an outage, subject to
local data availability. On reconnect, refresh the session and validate the
epoch before replay or publication. Fence stale publication atomically and
keep all unacknowledged journal entries. Resume only with valid
authority. Preserve the [0.2.8 access gate](release-notes/v0.2.8.md#mount-access-gate)
in 0.3.0. A new mount needs positive server access, and explicit denial shuts
down a running mount gracefully. Earlier clients may still mount offline.
Never count offline work as published or add a remote check to each file I/O.

#### Upgrade one Windows client at a time

These are the 0.3.0 release steps for `myvolume` on WinFSP drive `Z:`.
The 0.3.0 CLI reserves `studiofs upgrade` for program updates and moves
metadata operations to `studiofs mupdate`. Examples elsewhere
on this page using `upgrade <volume>` describe **0.2.x** binaries.

1. Inventory all computers, including offline ones, and their client roots,
   cache paths and versions. Verify a recoverable metadata backup for the
   backend, encryption keys and referenced S3 objects. Record snapshot IDs
   and cuts with `studiofs snapshot myvolume list`. Keep 0.2.8 available.
2. Close writers on this computer. Check upload and metadata progress with
   `studiofs perf Z: --section upload --section metadata --count 5`.
   [Confirm remote completion](user-guide/en/17-unplug-safely-studiofs-umount.md#wait-for-synchronization-to-be-confirmed)
   where possible. Run `studiofs umount Z:` and copy the stopped client root
   and any separate payload cache together. Leave peers mounted.
3. With the old binary run `studiofs compatibility myvolume` and
   `studiofs upgrade myvolume --dry-run`. Resolve blockers before replacing
   the binary. Install 0.3.0, keep the same local
   paths, then run `studiofs compatibility myvolume`. For an optional
   migration preflight, run `studiofs mupdate myvolume --dry-run`.
   Check backend, format, sessions,
   pending steps, local layout and unpublished events. Require
   `compatible_rw` and no pending steps for 0.3.0. Stop on an unknown
   result, denied access or a blocker below.
4. Run `studiofs mount myvolume Z: -d`. The mount validates existing state
   without running DDL. After interruption, repeat preflight before retrying the mount.
   Read an old file and verify create, overwrite, rename and deletion on a
   test file. Where an older peer is available, exchange writes in both
   directions, confirm pending changes arrive and remount that peer before
   upgrading it.
5. To roll back, repeat step 2. **Before replacing the binary**, run
   `studiofs compatibility myvolume` or `studiofs mupdate myvolume --dry-run`
   with the new client and the original `--cache-dir` if customized. Require
   `Rollback to 0.2.8: ready`. The report checks the cache recorded by the
   last writable 0.3.x mount: another cache is blocked, no record is unknown.
   A blocked or unknown result means stop and retain the cache. Reinstall 0.2.8 and remount the same cache, leaving
   committed additive schema revisions in place. For example, the 0.2.8
   migration planner rejects the test successor's `core=2` and its report
   says `upgrade_required` even though its mount tolerates that additive
   schema. Never run an older migrator to lower a revision.

#### When to stop or recover

Use the [existing evaluator](../crates/studiofs-meta/src/compat.rs) per
operation. The highest severity wins, with the first check breaking ties.
Keep all local work on every refusal.

| Condition | Required outcome |
|---|---|
| Dirty or staged payloads, pending uploads, unacknowledged events or unknown counters | Continue in place only with proven recovery of that exact cache. Otherwise stop, reopen it with the last compatible binary and drain uploads **and** metadata acknowledgements. Zero unpublished events alone does not prove a clean payload cache. |
| Compatible shared state and a proven clean cache that is lost, damaged or behind the replay floor without local recovery | Preserve any original files. In a fresh PowerShell session set `$env:STUDIOFS_CLIENT_ROOT` to a new empty directory, use a distinct cache and run `studiofs discover myvolume --meta $metaUrl` with the original endpoint in `$metaUrl`. Verify volume identity, checkpoint and peer data before use. Discovery cannot recover unpublished work. |
| Missing format-7 policy | `incompatible` (`volume_policy_missing`). Stop and recover the authoritative metadata. |
| Valkey with 0.2.5 or 0.2.6 | `discover` rejects `redis://` and `rediss://`. Decoding `redis_compatible` returns `MetaError::UpgradeRequired`. Install 0.2.8 before discovery. |
| Newer Valkey component | `upgrade_required`. Use a client supporting that registry. |
| Unknown, missing, older or malformed Valkey registry entry or mismatched library | Valkey layout validation returns `SharedMetadataError::RepairRequired`. Stop for explicit backend recovery. |
| Known outdated local layout or required PostgreSQL schema needing migration | `needs_migration`. Use only the documented, backed-up manual path for that step. |
| Newer or unknown local identity, newer volume, missing read capability, unknown event tag or wire, unsupported required payload codec or only newer checkpoints | `upgrade_required`. Use a capable binary. Stop replay before the offending batch. Never skip or translate unknown events. |
| Volume or only available checkpoint below the supported range | `incompatible`. Recover with the release that wrote it. |
| Readable but missing write authority | `compatible_ro` blocks publication. Restore authority with a capable client before resuming rollout. |
| Missing maintenance authority | Refuse cleanup, pruning and GC for that actor. Use a compatible maintenance binary. |
| Unsupported snapshot artifact format or schema | Refuse that snapshot mount with `unsupported_artifact_version`. Preserve the artifact and references. |
| Unsupported bytes encountered inside an S3 object | Fail that read with `EIO`. Never cache or replace the object. |

**Manual recovery only.** Before any separate irreversible transition,
account for every offline writer, drain all caches, stop mounts and maintenance,
and back up shared metadata, stopped local stores, keys, snapshot catalog,
artifacts and referenced objects consistently. Preserve checkpoint and event
history needed for replay. Block on unresolved work or snapshot reachability.
Routine rolling updates require no `mupdate`. Use it for explicit preflight,
recovery or deliberate cutover. Unsafe or non-additive steps never run
automatically and require an explicit `mupdate` cutover after a clean dry run.
Once an incompatible local
revision or required encoding commits, refuse binary rollback across it.
Use [disaster recovery](#rollback-limits). Never clear a cache or reinitialize
a volume to resolve incompatibility.

**0.3.0 release verification.** On Windows/WinFSP exercise both backends with real
baseline, 0.2.8 and 0.3.0 binaries. Race two first mounts. Separately, interrupt
PostgreSQL expansion via `mupdate` before and after commit, retry, then roll
back with pending uploads. Verify
old-peer remount, offline catch-up, fresh discovery, cold v2/v3 reads and
read-only `studiofs smount myvolume <snapshot-id> Y:` against the original
cut. Repeat mixed mounts, I/O, reconnect, refusal without data loss and
rollback on Linux/FUSE and macOS/macFUSE for each backend.

On both PostgreSQL and Valkey, start with a supported older peer mounted
read/write and a candidate with a pending compatible additive step. Use a
fixture step for 0.3.0, which has none. Mount the first
upgraded client without `mupdate`. Interrupt before and after commit and
retry the mount. Verify the step takes effect exactly once and the older
peer keeps reading and writing throughout, remounts read/write and converges.

**Interruption and recovery.** PostgreSQL commits the SQL and checksummed
ledger marker together. Failure before commit rolls both back. A lost reply
after commit leaves a marker that the next admitted mount skips. On timeout,
unknown history or missing DDL privileges, keep existing peers running and
have an administrator recheck `studiofs mupdate myvolume --dry-run` with
the new binary. Resolve privileges or history before retrying. A pending
explicit migration needs the stopped, backed-up procedure above.

On Valkey, `mupdate` verifies the binding, UUID, format, registry, loaded
library and policy. Format 7 to 7 succeeds without writes. No other format
transition is supported. Only an absent registry with a matching library
can be recovered explicitly. Check `studiofs mupdate myvolume --repair-schema --dry-run`
and backups before `studiofs mupdate myvolume --repair-schema`. Recovery
uses the prefix lease and verifies the resulting state. On lease loss or an
unknown outcome repeat preflight. Preserve partial or mismatched registries
for administrator recovery.

The rollback check uses the 0.2.8 reader and writer profile independently
of rolling readiness for the oldest peer. It requires local revision 6,
a supported clean payload index, known counters, clear staging, format 7,
write requirement 1, compatible replay capabilities and a readable serving
checkpoint. It evaluates declared encodings and available descriptors.
The release matrix verifies actual tail replay and cold object reads.
Activate and Contract recheck metadata and payload evidence with the local
metadata lock held. An incompatible local revision or required encoding
ends binary rollback at commit, even if a later policy change is reversible.

### Capability and refusal examples

Rows are release pairs: the first release owns the persisted state or has
activated the volume; the second is the binary acting on it. "Successor" is
the compiled test successor
([successor build](https://linear.app/valandreev/issue/SFS-1131)) or 0.2.7.
The fenced rows exercise the refusal behavior for clients outside the support
window or synthetic test-successor changes. A production activation that would
remove mount, read, write or delete from clients within the window must wait
except for the explicit BYOS exception above.

Outcome names map onto the capability evaluator
(`crates/studiofs-meta/src/compat.rs`): `MaintenanceForbidden` is a refused
maintenance operation (reason `maintenance_capability_missing`,
`schema_component_newer` or `schema_component_unknown`). `LocalUpgradeRequired` is `UpgradeRequired` with
`local_format_newer` or `local_format_unknown`, or `NeedsMigration` with
`local_format_outdated` for a local store older than the binary opens.

| Pair | Read / mount | Write / publish | Maintenance, GC, Janitor | Snapshot | Dump / load | Offline client with pending local writes | Rollback |
|---|---|---|---|---|---|---|---|
| 0.2.5 ↔ 0.2.5 | Supported | Supported | Supported | Supported | Supported | Publishes on reconnect | Not applicable |
| Successor state, 0.2.5 binary, successor capability not activated | Supported | Supported | Supported if `payload_gc` is unchanged; otherwise `MaintenanceForbidden` | Supported for artifacts it can decode; others `unsupported_artifact_version` | Load of a successor dump: `UpgradeRequired` (unsupported dump) | Publishes on reconnect | Supported: nothing activated |
| Successor state, 0.2.5 binary, capability activated as read-compatible (Activate raised the per-volume write-requirement field from volume policy; `metadata_format_version` unchanged) | Supported | `UpgradeRequired` at publication, from the write-requirement check; journal kept | `MaintenanceForbidden` | Mount of new artifacts refused; create refused | `UpgradeRequired` (unsupported dump) | Keeps serving locally; publication refused with `UpgradeRequired`; pending work kept until the binary is upgraded | Only before Contract, by the successor's documented deactivate step |
| Successor state, 0.2.5 binary, capability activated as read-incompatible | `UpgradeRequired` at mount and discover; an open mount stops replay at the last applied version | `UpgradeRequired` | `MaintenanceForbidden` | Refused | `UpgradeRequired` (unsupported dump) | Local journal kept; never discarded or reset | None after Activate |
| 0.2.5 state, successor binary | Supported | Supported until it activates | Supported | Supported | Loads 0.2.5 dumps | Publishes on reconnect | Not applicable |
| Unknown future ↔ 0.2.5 binary | `UpgradeRequired` for any unknown required capability, tag, checkpoint or payload format; `LocalUpgradeRequired` for an unknown local format | `UpgradeRequired` | `MaintenanceForbidden` | Refused with typed reason | `UpgradeRequired` (unsupported dump) | Local journal kept; refused at publication | No guarantee |
| Pre-0.2.5 ↔ 0.2.5 binary | Unsupported; adopt via 0.2.5 `studiofs upgrade` | Unsupported; format 7 fences old writers | Unsupported | Legacy stores require adoption | v4 `load` is refused | Upgrade the stopped cache in place | No downgrade after adoption |

## Rules

### Version-bump rules

The identities live in `crates/studiofs-meta/src/version.rs`. Each
is a `VersionIdentity` with the version this binary writes (`current`) and the
oldest it reads (`min_supported`); `check` refuses anything outside that range
with the typed `UnsupportedFormatVersion`. The version to change depends on the
persisted boundary:

| Change | Identity to bump | Not bumped |
|---|---|---|
| Shared volume layout or the `metadata_state` protocol all writers must speak (only the downgrade fence 6→7 adoption; from format 7 on, use capabilities) | `SHARED_VOLUME_FORMAT` (`FormatInfo.format_version`, `metadata_format_version`) | `LOCAL_METADATA_LAYOUT`, codecs |
| Key or value encoding of an existing local redb table | `LOCAL_METADATA_LAYOUT`, through the local revision marker and upgrader | shared format |
| New `MetaEvent` wire envelope | `EVENT_CODEC_WIRE`; a new event kind is a new append-only tag instead | shared format |
| New serving checkpoint suffix | `SERVING_CHECKPOINT_FORMAT` (keep older formats in range) | shared format |
| Serving-state schema change | `SERVING_CHECKPOINT_SCHEMA` | checkpoint format |
| Additive PostgreSQL table, column or index | a new step in `pg_engine::migrations::MIGRATIONS`, which raises its component (`POSTGRES_CORE_SCHEMA` for `core`); `POSTGRES_PAYLOAD_GC_SCHEMA` only when the Janitor's GC schema changes | every identity above |
| Payload index, snapshot artifact, dump, STFS, SFEC | the owner constant listed in `version.rs` | every identity above |

The two identities are independent. The local redb revision
comes from its own marker (`read_local_revision`; an unmarked format-6 header
is revision 6) and is checked against `LOCAL_METADATA_LAYOUT`, which is 6 in
0.2.5. Shared `FormatInfo`, the descriptor,
`check_pg_volume_format`, and publication use
`SHARED_VOLUME_FORMAT`, which is 7 in 0.2.5. No assertion ties the two
together.

`CLIENT_RELEASE` (the binary's `CARGO_PKG_VERSION`) is informative only. It
appears in diagnostics and, later, in session records; it is never a storage
compatibility gate.

`FormatInfo`, `MetadataConfig`, `PostgresConfig`, `RemoteStoreConfig`, and
`EncryptionConfig` keep `deny_unknown_fields`. `decode_format_info` reports
an unknown field or enum variant (for example a new `MetadataBackend`) as
`MetaError::UpgradeRequired` with the schema identifier when it meets the
diagnostic redaction rules. Invalid types and malformed values are decoding
errors. A new optional field must use `#[serde(default, skip_serializing_if = ...)]` so a
volume that does not use it keeps byte-identical `FormatInfo` and stays
readable by 0.2.5. A field or variant that a volume needs (such as the 0.2.7
Redis backend) is a required capability: writing it fences 0.2.5 readers with
`UpgradeRequired`, which is the intended outcome.

### Test successor

The compiled test successor is `studiofs` built with the
test-only `test-successor` Cargo feature. It plays the newer release in the
forward-compatibility matrix. Each format issue adds its
change in the owning code behind `#[cfg(feature = "test-successor")]` and
registers one `SuccessorChange` in `CHANGES` in
`crates/studiofs-meta/src/test_successor.rs`. The entry records the change
kind (`postgres_migration`, `event_kind`, `checkpoint_format`, or
`local_format`), the rollback class (`reversible` or `irreversible`), and the
identity bump, if any. A crate other than `studiofs-meta` forwards the feature
from its own manifest and the `studiofs` feature list. The successor only adds
behavior. It never changes a baseline encoder.

`studiofs internal version-identities` prints the identities from
`version::IDENTITIES` and the declared changes as JSON. An identity that a
successor change bumps must appear in that list. `baseline` 0 marks an
identity that the baseline does not report. Each identity has at most one
bump; changes that share an identity declare one combined bump.
`python3 tools/test_successor/build.py` builds the baseline and the successor
(`target/test-successor/`). It diffs both reports and fails unless every
`current` difference is a declared bump and every `min_supported` value is
unchanged. It writes `target/test-successor/manifest.json` with the source
commit, both binary SHA-256 values, both identity lists, and the declared
changes. `--require-complete` also requires one change of each kind, plus
one reversible change and one irreversible change. The compatibility matrix runs that check
before the matrix (`python3 tools/test_successor/run_compat_matrix.py`,
invoking the registered `studiofs-e2e` scenario `mounted-forward-compat-matrix`
and publishing `forward-compat-matrix.json` under the run sandbox).

Release builds cannot contain the successor. The feature raises a
`compile_error!` without `debug_assertions`, and the Linux quality gate checks
that refusal. `tools/release/package.py` also rejects a binary that embeds the
successor marker `STUDIOFS-TEST-SUCCESSOR-BUILD`.

### Pending local writes

Local writer state can be newer than shared state. A compatibility refusal
never deletes, resets or rewrites the local journal, the redb metadata, or
dirty payload index entries. Refused publication leaves the work unpublished
and reports `UpgradeRequired`. Upgrade the binary and reconcile the journal
before publication. On a volume explicitly activated for BYOS, compare the
ordinary head and attachment revision in the same publication transaction or
script. Check active slots and the retirement history. A winning attachment
leaves the losing claim and dependent edits in the client's local journal.
The optional [redb projection and recovery tables](adr/0024-byos-attachment-contract.md#encoding-replay-and-recovery)
preserve the acknowledgement barrier while independent writes proceed.
On an activated volume with held work, the client durably records the
source ranges of each publication version before dispatch. Replay cannot
acknowledge a later edit solely because it has the same encoded value.
Local-only draft bindings retain their journal rows during sparse pruning.
BYOS conflicts require explicit recovery. Keep the stopped client's complete
metadata and payload caches together.
`studiofs mupdate` refuses to run while a mount holds the
cache (`crates/studiofs/src/cli/mupdate.rs:16`) and owns the redb lock across
both commits. A successor's Activate must not invalidate pending 0.2.5 work
that it can still apply; if it cannot, the operator documentation must say so
before Activate.

### Rust consumers of the BYOS additions

The rolling client guarantee concerns persisted and wire formats. Two
public Rust structures also changed. Exhaustive literals from the earlier
source tree require changes when recompiling against this version.

- For `studiofs_meta::PgSyncDiagnostics`, use `byos_quarantined_events: 0`
  when there is no held work, or use `..Default::default()` for omitted
  fields. Old JSON without the field decodes to zero. Zero is omitted on
  serialization. A nonzero count is part of the recovery status.
- For `studiofs_meta::shared_metadata::PublishEventBatchRequest`, use
  `attachment_cut: None` for ordinary publication. This request is an
  in-process transport argument. The journal coordinator supplies the
  checked head and revision for activated publication. Omitting proof
  there fails closed. External callers cannot mint it by filling public
  version fields.

### Snapshot and GC

Destructive work runs only when the actor's maintenance capability matches the
volume policy. GC never deletes an object referenced by a checkpoint, artifact
or event that some supported reader still needs. A 0.2.5 Janitor that meets a
newer `payload_gc` stops before claiming. Snapshot cleanup must not delete an
artifact whose version it cannot decode.

### Offline clients

An offline client has no way to learn about Activate. On reconnect it
revalidates the policy epoch before its first publication and its first replay
batch. A client offline across Activate keeps its local work and fails closed
at publication or replay with a typed reason.

Because an expired session lease in `client_sessions` does not prove that an
offline client has no unpublished local work, `studiofs mupdate NAME --feature CAP --phase activate`
treats expired unsupported sessions as blockers by default unless the operator
explicitly passes `--accept-offline-clients`.

### Explicit feature cutover (`studiofs mupdate --feature`)

Operators drive per-volume Expand–Migrate–Activate–Contract transitions through
`studiofs mupdate <name> --feature <cap> --phase <expand|migrate|activate|deactivate|contract>`:

- `--dry-run` inspects the volume policy, transition epochs, rollback boundary,
  eligible and blocking active sessions, expired unsupported sessions, whether
  a published serving checkpoint exists for the policy's (unchanged) checkpoint
  descriptor, and snapshot/GC state, without mutating anything. It may run
  while the volume is mounted; every other cutover requires it unmounted.
- `expand` (`available`) and `migrate` (`compatible`) must keep supported
  clients writable. Block the phase if its declaration alone would fence
  a reader, as with tag 23 on a mixed PostgreSQL volume.
- Before `activate` or `contract`, including a dry run, select the payload
  cache recorded by the last writable live mount. Pass the same `--cache-dir`
  if needed. If the record is missing or unreadable, mount once with this
  release and unmount cleanly. Older clients ignore this additive local redb
  setting. If one used a different cache after the record was written, mount
  once with this release using that cache and unmount cleanly before cutover.
- `activate` (`required`) atomically checks readiness under the `volumes` and
  `metadata_state` row locks used by publication, raises `write_requirement`
  when gating a write capability, and fences stale writers.
- `deactivate` rolls back `required -> compatible` or `compatible -> available`
  before `contract`. It removes every role and refuses `--role`.
- `contract` (`retired`, terminal) is per volume, runs no DDL and is allowed
  only from `available`, so a feature in use must be deactivated first;
  `deactivate` is refused after `retired`.
- The database-wide check gates the `MigrationPhase::Contract` DDL step: it is
  refused while any volume in the database lacks a policy or still has the
  feature `compatible`, `required` or in a required set.
- Each applied transition is recorded in `volume_protocol_history` with the
  command (feature, phase, roles, write requirement and
  `--accept-offline-clients`) as the actor.

### Rollback limits

BYOS is irreversible once activated. Detach retires the identity and frees
the name. It does not lower the writer floor or relax any role. Keep the
extension checkpoint, ordered tail and receipts. The generic deactivation
procedure below cannot remove these requirements. Serving checkpoint 4
remains unchanged. Snapshot mounts expose only unavailable placeholders
from their immutable root manifest and never contact external storage.

- **Before Activate.** Additive Expand/Migrate work leaves the baseline
  serving format in place. A feature can return from `compatible` to
  `available`. A committed monotonic schema revision stays applied and can
  still prevent older binaries from running `init`, `load` or `upgrade`.
- **After Activate.** A successor may document a `deactivate` transition
  before Contract. It moves the policy forward to a new epoch and does not
  translate bytes. Once a required new encoding has been persisted, older
  readers still need a compatible checkpoint and a replayable retained tail.
  Downgrade after irreversible activation is unsupported. `retired` is
  terminal and Contract DDL has no down-migration.
- **Local test-successor revision.** Prepare and verification leave revision
  6 readable. The irreversible step commits `local_redb_revision = 7` with
  `local_redb_upgrade_stage = 3` in the same redb transaction. Retry can
  clear the stage marker. The revision stays at 7 and the baseline refuses
  the cache without rewriting it.
- **0.2.5 adoption.** `studiofs mupdate` first applies pending database-wide
  migrations, then takes shared format 5 through 6 if needed and commits
  format 7 and the baseline policy. The format-7 commit fences 0.2.0–0.2.4
  publication. Each stopped cache then finishes local adoption and any
  payload-index upgrade. Retry the same command after interruption. The
  shared format and committed migrations stay applied, and local journals and
  payloads stay on disk.
- **Disaster recovery.** Restore a consistent pre-cutover backup of the
  shared backend, local metadata and payload stores with the matching binary.
  Recovery from that point can lose later published or local changes.

## Operator-facing migration rules

Operators check a volume with `studiofs compatibility <volume>` and
`studiofs mupdate <volume> --dry-run` before they upgrade
([user guide chapter 32](user-guide/en/32-upgrades-and-version-compatibility.md)).
Every change to a persisted boundary keeps those two reports accurate:

- Every new `ReasonCode` needs an `action()` text an operator can follow. The
  report prints that text as is.
- Every migration (a `pg_engine::migrations` step, a local layout or format
  bump) must be visible in `studiofs mupdate --dry-run`: as a pending step, or
  as a `Volume format` or `Layout` line. It must also change the evaluator
  result that `studiofs compatibility` prints. A migration visible in neither
  is a bug.
- The compatibility lines in `studiofs status` stay local only: they add no
  PostgreSQL or object-store call and no full scan. Shared checks belong to
  `compatibility` and `mupdate --dry-run`.
- Reports never print connection data or secrets: no DSN, password, token, key,
  or S3 credential. `FormatInfo` must not reach a `Debug` line, an error, or a
  report. Map backend errors to a fixed operation message, as
  `read_shared_facts` does.
- Reports are read-only and open local redb read-only. A mount holds the redb
  lock, so `compatibility` refuses with an explicit "unmount first" message on
  the mounting computer; other computers see the mount as a session.
- The report decides operations with `VolumeProtocol::compatibility_decision`
  on the baseline requirements and the serving checkpoint encodings, as mounts
  do. A refusal of the whole volume (newer schema or policy, missing policy,
  outdated local format) is reported before any operation is evaluated.
- Known duplication to remove: the write-requirement-newer refusal is checked
  in `VolumeProtocol::check_operations` and again as a report override in
  `cli/compatibility.rs`. Move it into `compatibility_decision` with its own
  `ReasonCode` when that reason is added to `compat.rs`.
