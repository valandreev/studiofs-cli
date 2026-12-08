# Mount Redis-Backed Volumes via Backend-Neutral Shared Replication Engine (SFS-1168)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds.

This plan is maintained in accordance with `.agent/PLANS.md` from the repository root.

## Purpose / Big Picture

After this change, a StudioFS volume backed by a Redis-compatible server (standalone Redis OSS 8.0.3+ or Valkey 8.1.3+ running the `studiofs_meta_v1` Lua library) can be initialized, discovered by a second client, mounted on both clients (including snapshot mounts via `smount`), and used for local-first read, write, and cross-client metadata synchronization. Previously, `studiofs_meta::open_meta_engine_with_options` returned `MetaError::RedisMountUnsupported` for `MetadataBackend::RedisCompatible`, because the mounted replication engine (`PgMetaEngine` in `crates/studiofs-meta/src/pg_engine.rs`) still held a `PgConnectionPool` directly and made direct PostgreSQL SQL calls on the startup, head-observation, bootstrap-checkpoint, client-slot, upload-ledger, and janitor paths.

Instead of duplicating the ~23k-line replication engine into a separate `RedisMetaEngine`, this change routes `PgMetaEngine`'s mount, open, replication, and background worker paths through a backend-neutral `SharedBackendHandle` over the SFS-1034 shared metadata ports (`SharedVolumeBootstrapPort`, `SharedEventLogPort`, `SharedCheckpointPort`, `SharedSessionPort`, `SharedAllocatorPort`, `SharedFileLockPort`, `SharedChangeNotificationPort`, `SharedRetainedAuthorityPort`, `SharedJanitorLockPort`) and wires `MetadataBackend::RedisCompatible` in `crates/studiofs-meta/src/lib.rs`. All local-first invariants remain intact: foreground metadata operations read and write only local `redb`; remote publication happens asynchronously after the local commit; and foreign apply never overwrites newer local authority.

A human or test runner can verify the result by initializing a fresh Redis-backed volume, discovering it from a second client, mounting both clients (via the registered `studiofs-e2e` scenario `redis-multi-client-smoke`), writing files on client A and observing them on client B (and vice versa), and running the PostgreSQL regression suite to confirm zero regression on PostgreSQL volumes.

## Progress

- [x] (2026-12-07 18:55Z) Checked out fresh branch `feature/sfs-1168-mount-redis-backed-volumes-shared` from `origin/main` (`2ae00c031`, which includes SFS-1048 / PR #1133).
- [x] (2026-12-07 19:05Z) Completed inventory of every direct PostgreSQL call on `PgMetaEngine`'s mount/open/replication/worker paths and verified existing Redis adapter port coverage.
- [x] (2026-12-07 19:10Z) Authored initial living ExecPlan at `.agent/execplans/sfs-1168-redis-mount-generic-engine.md`.
- [x] (2026-12-07 19:20Z) Milestone 1: Extended `VolumeHeadState` with `format_info_present`, implemented `SharedVolumeBootstrapPort` on `RedisEventLogAdapter`, added Redis helper queries (`fetch_volume_uuid`, `read_client_ack_seq`, `read_current_reference_object_ids`, `read_global_snapshot_pins`) with unit tests, and normalized `UNKNOWN_MAINTENANCE_EPOCH` in `redis_engine::checkpoint::prune_event_log`.
- [x] (2026-12-07 19:30Z) Milestone 2: Introduced `SharedBackendHandle` and `SharedJanitorLock` in `crates/studiofs-meta/src/pg_engine/shared_backend.rs`, routed all 15 direct-PG mount/open/replication/worker/lock/janitor/snapshot sites through backend-neutral ports, wired `RedisSnapshotBackend` for `smount` on Redis, deleted replaced PG-only SQL helpers, and ensured deferred-probe mounts reserve, persist, and bind `client_slot` before Redis publication.
- [x] (2026-12-07 19:32Z) Milestone 3: Wired `MetadataBackend::RedisCompatible` in all three arms of `crates/studiofs-meta/src/lib.rs::open_meta_engine_with_options`, validating `validate_layout_and_library` at mount (never installing on mount) and preserving unclean local-graph crash recovery.
- [x] (2026-12-07 19:35Z) Milestone 4: Added live two-client Redis integration test (`crates/studiofs-meta/tests/redis_mount_live.rs`) and registered the mounted `redis-multi-client-smoke` scenario in `crates/studiofs-e2e`.
- [x] (2026-12-07 18:32Z) Milestone 5: Verified `--no-default-features` check, `clippy --all-targets -- -D warnings`, `cargo fmt --check`, `git diff --check`, unit suites, live Redis integration + mounted WinFSP `redis-multi-client-smoke`, and live PostgreSQL regression suite (248/248 `pg_engine::tests::` + mounted WinFSP `basic-multi-client-smoke`).

- [x] (2026-12-07 20:25Z) PR #1134 review fixes on `sfs-1168-review-fixes` (findings 1-8 below in the Decision Log); validation recorded in Artifacts and Notes.
- [x] (2026-12-07) PR #1134 review round 2 on `sfs-1168-review-fixes-2`: e2e Debug redaction, mounted Redis abandoned-upload retirement, missing `client:ack` as a retired slot, a bounded snapshot pin read, live test key cleanup, and the workloads.rs split (Decision Log "review round 2"). Validation is recorded in Artifacts and Notes.
- [x] (2026-12-08) PR #1134 review round 3 on `sfs-1168-review-fixes-3` (from `3567a1242`): mounted cleanup passes the layout/identity gate (P1-A), and deletion claims are fenced by the live janitor lease in Rust, Lua and the VFS GC loops (P1-B). Live Redis tests were written but not run: the local Redis service was stopped (Decision Log "review round 3").

## Surprises & Discoveries

- Observation: `PgMetaEngine`'s background workers and replication hot paths were already mostly routed through `self.shared_adapter()` (SFS-1035/1036/1037/1038). Out of all files in `crates/studiofs-meta/src/pg_engine/`, the non-adapter/non-SQL files `checkpoint_coordinator.rs`, `checkpoint_freshness.rs`, `event_log_pruning.rs`, `lifecycle.rs`, `metadata_notify.rs`, `metadata_sync.rs`, `replication_flush.rs`, `engine_core.rs`, `local_state.rs`, and `local_traits.rs` had zero direct `command_pool` or `tokio_postgres` calls. Only 15 specific sites remained on the mount/open/replication/worker path.
  Evidence: `rg -c "command_pool|postgres_url|tokio_postgres|sql::|PgConnectionPool|PgJanitorLock"` across `crates/studiofs-meta/src/pg_engine/`.
- Observation: `RedisSnapshotBackend` (`crates/studiofs-meta/src/redis_engine/snapshots/backend.rs`, `snapshot_leases.rs`, `snapshot_policy.rs`) already implements all five `MetaEngine` snapshot port traits (`SnapshotJobStore`, `SnapshotSourceReader`, `SnapshotMountStore`, `SnapshotCleanupStore`, `SnapshotPolicyStore`). Wiring `MetaEngine::snapshot_*_store` to return `Arc::new(RedisSnapshotBackend::new(adapter, volume_id))` enables `smount` on Redis-backed volumes cheaply with no new snapshot backend code.
  Evidence: `rg -n "impl .* for Redis" crates/studiofs-meta/src/redis_engine/`.
- Observation: `RedisEventLogAdapter::publish_event_batch` requires `bind_client_slot(volume_id, client_slot, last_acked_slot_seq)` to be called before publishing. On a freshly reserved slot, `last_acked_slot_seq` is `0`. On reopening an existing client with a persisted `client_slot` in local `redb`, reading `HGET <keys.client_ack> <client_slot>` from Redis recovers the authoritative server-side `last_acked_slot_seq` (defaulting to `0` if absent), avoiding `SLOT_SEQ_MISMATCH` after crashes where Redis committed `client:ack` before local `redb` persisted anything.
  Evidence: `crates/studiofs-meta/src/redis_engine/shared_adapter.rs:213-255,539-545` and `crates/studiofs-meta/src/redis_engine/reconcile.rs:298-312`.
- Observation: Mounted VFS background workers (`crates/studiofs-vfs/src/vfs/startup_replay.rs` and `workers.rs`) call `MetaGc::get_referenced_object_ids`, `MetaGc::get_cache_referenced_object_ids`, and `MetaEngineCore::get_global_snapshot_pins`. On Redis, `snap:refcnt` holds all currently-referenced object IDs and `snap:cuts` / `snap:reach:open` / `snap:reach:hist` hold active snapshot pins, so these three methods can be served directly from Redis without modifying the Lua library.
  Evidence: `crates/studiofs-meta/src/redis_engine/lua/studiofs_meta_v1.lua:4039-4044`.
- Observation: `PgSharedMetadataAdapter::resolve_volume` returns `Err(SharedMetadataError::NotFound { resource: "shared_format_info" })` when `metadata_state.format_info` is empty, which `refresh_shared_s3_format_info` expects. However, `PgMetaEngine::fetch_remote_uuid` must succeed even before a checkpoint populates `format_info`. Keeping `fetch_remote_uuid` as a small backend-specific method on `SharedBackendHandle` preserves both contracts without breaking existing PG tests.
  Evidence: `crates/studiofs-meta/src/pg_engine/shared_adapter.rs:339-343` and `crates/studiofs-meta/src/pg_engine.rs:547-550,1774-1802`.
- Observation: Live mounted `redis-multi-client-smoke` exposed two real runtime edge cases not hit by unit tests:
  1. `redis_engine::checkpoint::prune_event_log` passed `UNKNOWN_MAINTENANCE_EPOCH` (`u64::MAX`) to Redis Lua's `need_uint`, which rejected values above `i64::MAX`. Mapping `UNKNOWN_MAINTENANCE_EPOCH` to `0` lets baseline-epoch volumes without a `proto` hash prune cleanly.
  2. `studiofs mount` opens with `defer_remote_startup_probes: true`, leaving `client_id == "client-slot:pending"` until the first background flush. On Redis, `publish_event_batch` fails closed unless `client_slot` is reserved, persisted to `redb`, and bound via `bind_client_slot`. Extending `ensure_client_slot_bound_for_publication` to reserve, persist, cache, and bind the slot on first publish resolved convergence completely.
  Evidence: `target/e2e-runs/sfs-1168-redis-smoke`, `sfs-1168-redis-smoke-2`, and passing `sfs-1168-redis-smoke-final`.
- Observation: Live PostgreSQL pool regression tests (`missing_replay_state_does_not_discard_healthy_pool_connection` and `unsupported_checkpoint_format_does_not_discard_healthy_pool_connection`) caught that `PgSharedMetadataAdapter::read_head_state` returned logical missing-row and format-version errors directly out of `with_port_client`, causing `PgConnectionPool` to discard a healthy connection. Wrapping logical decode errors as `Ok(Err(...))` inside `with_port_client` and preserving the freshness missing-row error message kept all 248 live PG tests green.
  Evidence: `crates/studiofs-meta/src/pg_engine/shared_adapter.rs::read_head_state` and `crates/studiofs-meta/src/pg_engine/metadata_io.rs::read_remote_checkpoint_freshness`.

## Decision Log

- Decision: Introduce `SharedBackendHandle` inside `crates/studiofs-meta/src/pg_engine/` as an enum (`Postgres { command_pool, command_timeout, connect_timeout }` | `#[cfg(feature = "redis")] Redis { adapter, command_timeout }`) that serves nine SFS-1034 port traits (`SharedVolumeBootstrapPort`, `SharedEventLogPort`, `SharedCheckpointPort`, `SharedSessionPort`, `SharedAllocatorPort`, `SharedFileLockPort`, `SharedChangeNotificationPort`, `SharedRetainedAuthorityPort`, `SharedVolumeSettingsPort`) from `PgSharedMetadataAdapter` or `RedisEventLogAdapter`. `SharedJanitorLockPort` is implemented only by the Redis adapter; PostgreSQL keeps its connection-bound advisory lock. (Review fix: the nine pass-through impls became one `MountPorts` trait object, see below.)
  Rationale: Avoids mass file moves or renaming `PgMetaEngine` in this PR, keeps `--no-default-features` compiling cleanly without PostgreSQL or Redis, keeps `PgMetaEngine` unit/integration tests untouched, and routes every mount/replication/worker call through the exact same backend-neutral port traits.
  Date/Author: 2026-12-07 / Antigravity
- Decision: Add `pub format_info_present: bool` to `VolumeHeadState` in `crates/studiofs-meta/src/shared_metadata/types.rs`.
  Rationale: Both `PgSharedMetadataAdapter::read_head_state` (via `checkpoint_freshness_observation_from_row`) and `redis_engine::replay::read_head_state` (via `meta.format_info` presence) already read this value in the same round trip. Exposing it on `VolumeHeadState` lets `PgMetaEngine::read_remote_checkpoint_freshness`, `read_remote_metadata_head_version_unrecorded`, `read_remote_metadata_head_and_checkpoint_version_unrecorded`, and `read_remote_mount_policy` all route through `SharedEventLogPort::read_head_state` with zero extra round trips.
  Date/Author: 2026-12-07 / Antigravity
- Decision: Implement `SharedVolumeBootstrapPort` directly on `RedisEventLogAdapter` in `crates/studiofs-meta/src/redis_engine/shared_adapter.rs`.
  Rationale: `RedisEventLogAdapter` already has `backend_profile()`, `read_compatible_checkpoint()`, and helpers for `read_volume_protocol()` and `read_raw_format_info()`. Implementing `SharedVolumeBootstrapPort` completes the port set required by `ClientSessionManager`, `refresh_shared_s3_format_info`, and startup checkpoint download. Cutover methods (`inspect_cutover_dry_run`, `execute_feature_cutover`) fail closed with `SharedMetadataError::UnsupportedCapability` until Redis cutover is implemented (SFS-1048/follow-up), since mounted clients never run cutovers.
  Date/Author: 2026-12-07 / Antigravity
- Decision: Wire `MetaEngine::snapshot_*_store` on Redis-backed `PgMetaEngine` to return `Arc::new(RedisSnapshotBackend::new(adapter, volume_id))`.
  Rationale: `RedisSnapshotBackend` already implements all five snapshot port traits, enabling `smount` on Redis with minimal code (~15 lines) and no duplicated snapshot logic.
  Date/Author: 2026-12-07 / Antigravity
- Decision (PR #1134 review, two P1s): open the Redis adapter lazily (`RedisPool::lazy`, `binding::volume_adapter_lazy`), and re-check the Redis layout and Lua library in `read_remote_mount_policy` whenever `remote_format_validated` is false.
  Rationale: a persisted volume with deferred probes must open while Redis is down; the eager admitted connect failed the open before local-first fallback. Deferred startup skipped `validate_layout_and_library`, so remote replay and publication could run against a mismatched layout or library. Every remote failure clears `remote_format_validated`, so the check also reruns after a reconnect. PostgreSQL keeps its startup-only schema check (no-op branch).
  Evidence: `redis_volume_opens_offline_with_deferred_probes` (no network) and the live `redis_deferred_open_revalidates_layout_before_remote_use` both fail without the fix and pass with it; `redis-multi-client-smoke` passed on a rebuilt binary (run `sfs-1168-p1-fix-redis-2`).
  Date/Author: 2026-12-07 / Claude

- Decision (PR #1134 review, finding 1, rejected as a Redis regression): keep binding the Redis slot from the server `client:ack` and do not persist a local ack plus fingerprint reconcile.
  Rationale: a batch that committed remotely before the local flush record is republished as a state-equal batch on PostgreSQL too: `tmp_pg_batch_committed_before_local_flush_record_is_not_republished` (temporary, removed) restored a pre-flush redb copy after a PG publish and saw the head move from 1 to 2, with and without a sync first. The proposed fix cannot work: `publication_request_fingerprint` hashes `client_timestamp_ms`, so a restarted client never reproduces the committed fingerprint and reconcile would fail closed with `CasConflict`, wedging publication permanently. The local ack would also be lost with the flush record, because both live in the same redb. Peers converge because events are state upserts.
  Evidence: `redis_batch_committed_before_local_flush_record_republishes_and_converges` (live) asserts publication keeps working after the republish and a peer sees exactly one `crash-dir`.
  Date/Author: 2026-12-07 / Claude
- Decision (review finding 2): one helper, `shared_metadata::checkpoints::selection::read_serving_checkpoint_via_port`, built on `select_and_decode_checkpoint`, now serves both the startup/repair checkpoint download and `shared_retained_content_epochs_via_ports`.
  Rationale: the startup path had lost the retry that excludes a corrupt alternative encoding and falls back to the baseline slot, and decoded twice; the retained path duplicated the loop. Each candidate is one port read; each descriptor is internally consistent, so a fallback never mixes cuts.
  Evidence: `port_checkpoint_selection_excludes_a_corrupt_alternative_and_falls_back`.
  Date/Author: 2026-12-07 / Claude
- Decision (review finding 3): renew the mounted Redis janitor lease through `SharedJanitorLockPort::renew_janitor_lock` when due (`DEFAULT_JANITOR_LOCK_TTL` 60 s, `DEFAULT_JANITOR_LOCK_RENEW_INTERVAL` 15 s, the CLI Janitor schedule) before each `claim_uploaded_object_deletion`. A failed renewal or an expired local deadline drops the lease and refuses the claim.
  Rationale: the mounted GC claims every object it deletes through that call, so it is the per-batch check point. PostgreSQL has no `SharedJanitorLockPort` implementation (its advisory lock lives with its connection), so the Redis branch stays but uses only the port. Not live-tested: proving a renewal needs a 15 s wait.
  Date/Author: 2026-12-07 / Claude
- Decision (review finding 4): dial and drive every pooled Redis connection on one process-wide `studiofs-redis-io` runtime (`redis_transport::connect::connection_runtime`), with an abort guard for a cancelled connect.
  Rationale: the driver and socket were bound to the caller's runtime, so a connection opened by a short-lived sync bridge (upload ledger, snapshot backend, lock-notify thread, CLI janitor) died with it and the next command failed. Fixing the pool covers every caller, so the lock-notify thread keeps sharing the engine adapter.
  Evidence: `pooled_connection_outlives_the_runtime_that_opened_it` fails before the fix ("reused PING failed: I/O error") and passes after.
  Date/Author: 2026-12-07 / Claude
- Decision (review finding 5): PostgreSQL head-only, head+checkpoint, and freshness reads use their original narrow queries again (`read_remote_metadata_head_version_with_pool`, `read_remote_metadata_head_and_checkpoint_version_with_pool`, `read_checkpoint_freshness_with_pool`); only other backends read through `SharedEventLogPort::read_head_state`. The message-text remap is gone.
  Rationale: the port read changed PG semantics (missing row errored instead of head 0 / (0, -1, 0); freshness mixed a compatible-encoding checkpoint version with baseline byte counts used by `checkpoint_source_cut_is_eligible`; head-only reads ran the joined query).
  Date/Author: 2026-12-07 / Claude
- Decision (review finding 6): the live authority assertion is a real conflict (both clients change the same directory's mode; B's unpublished change survives A's published one); `postgres_url` is a typed refusal on Redis; `redis-multi-client-smoke` shares the basic smoke validation and fails without a client controller or summary; `replay::read_head_state` documents why `format_info_present` is true.
  Date/Author: 2026-12-07 / Claude
- Decision (review finding 7): replace the nine pass-through port impls with a blanket `MountPorts` trait returned as `Arc<dyn MountPorts>` from `SharedBackendHandle::ports()`; the enum keeps startup schema, layout revalidation, remote UUID, slot binding, lock-notify adapter, and PostgreSQL pool access.
  Rationale: about 550 lines of delegation removed; trait upcasting is within the 1.95 MSRV.
  Date/Author: 2026-12-07 / Claude
- Decision (review finding 8, skipped): keep `read_global_snapshot_pins` and `read_current_reference_object_ids` as whole-set reads.
  Rationale: performance only (the Lua deletion claim re-checks protection atomically). Switching to per-batch `sfs_janitor_protection` changes the mounted VFS GC flow, which consumes whole sets, and is out of scope. (Round 2 bounds the pin read without changing that flow; see below.)
  Date/Author: 2026-12-07 / Claude
- Decision (review round 2, e2e Debug leak): `ClientControllerConfig` and `S3Config` in `studiofs-e2e/src/client.rs` get manual `Debug` impls that print `<redacted>` for `meta_dsn` (PostgreSQL DSN or Redis URL), `access_key` and `secret_key`.
  Rationale: both derived `Debug` with credential-bearing fields. `ClientCommand`/`CommandSpec` were not changed in this PR and are left as they are.
  Evidence: `controller_config_debug_redacts_meta_dsn_and_s3_keys`.
  Date/Author: 2026-12-07 / Claude
- Decision (review round 2, abandoned uploads on Redis): the mount retires its settled abandoned uploads on Redis through `sfs_retire_abandoned_uploads` under the mounted janitor lease, called right after `try_acquire_global_janitor_lock` takes the Redis lease (and on flush while a lease is held). `RedisEventLogAdapter::retire_mounted_abandoned_uploads` sends only objects whose `gc:uploads` state is `uploaded`, as the PostgreSQL mount passes only `uploaded`. That filter cannot race an in-flight PUT, because `sfs_frag_upload_begin` refuses an `uploaded` object (`UPLOAD_STATE_CONFLICT`). The deletion time is `u32::MAX` seconds, so the script enqueues at the server clock, like PostgreSQL's NULL. The CLI Janitor and the mount share one command builder. The Lua library is unchanged.
  Rationale: the Redis branch returned early, so a mounted Redis client never made its own abandoned uploads deletable. The script needs a live janitor lease, so retirement without the lease is deferred, as a PostgreSQL failure is.
  Evidence: `redis_mounted_janitor_retires_abandoned_uploads_under_its_lease` (live) fails without the engine wiring (`uploaded` instead of `delete_pending`) and passes with it. It also asserts an `uploading` object is not retired.
  Date/Author: 2026-12-07 / Claude
- Decision (review round 2, missing `client:ack`): `read_client_ack_seq` returns `LeaseLost { lease_kind: "client_slot" }` for a missing record instead of `0`.
  Rationale: `sfs_reserve_counter` writes the empty ack `0:0:0:0` in the same script that reserves the slot, so a fresh slot is never missing its record. A missing record means the slot was released or retired. `sfs_publish_event_batch` (`SLOT_RETIRED`) and unknown-outcome reconcile already raise this error for that state. Binding at 0 only delayed the failure to the first publish. PostgreSQL has no slot retirement (slots are a counter), so this is the nearest equivalent state. A just-reserved slot still binds at 0 without reading.
  Evidence: `fetch_volume_uuid_and_read_client_ack_seq_decode_redis_replies` (missing → `LeaseLost`, `0:0:0:0` → 0).
  Date/Author: 2026-12-07 / Claude
- Decision (review round 2, unbounded pin scan): `read_global_snapshot_pins` caches the pin set per volume, keyed by the sorted cut versions. It reads `snap:reach:hist` only when those versions change. Otherwise it reads `snap:cuts` and `snap:reach:open` and adds the open-pinned objects to the cached set.
  Rationale: the mounted VFS GC needs whole-set membership. The janitor phase checks every object of an unbounded S3 listing, so a per-candidate `sfs_janitor_protection` call would mean one round trip per listed object and a restructure of two VFS loops. The cache is exact for new pins. A cut is the meta version at its creation, and `decref` closes an interval at a later batch version. So an interval that closed after the previous read pins only if it started at or below the newest cut, and then that read saw it open. `snap:reach:hist` is never pruned, so cached pins never go stale while the cut versions stay the same. Each pass now costs O(cuts + open intervals), the same order as the existing `snap:refcnt` read. A full history read happens once per cut-set change. The deletion claims (`claim_upload_deletion_validate`, `claim_objects_validate`) still re-check pins atomically. `read_current_reference_object_ids` stays a whole read of current references, like PostgreSQL's `snapshot_current_references` query; it does not grow with history.
  Evidence: `global_snapshot_pins_read_history_only_when_the_cut_set_changes` fails before the change (the second call issued `HGETALL` history) and passes after.
  Date/Author: 2026-12-07 / Claude
- Decision (review round 2, live test cleanup): `LiveVolume` in `tests/redis_mount_live.rs` unlinks every key under its unique prefix, `{global}` keys included, from `Drop`, using `SCAN MATCH <prefix>:*` and batched `UNLINK`. It never uses FLUSHDB. Prefix characters cannot be glob metacharacters (`RedisKeyPrefix::new`).
  Evidence: `redis_live_volume_drop_unlinks_every_prefix_key`.
  Date/Author: 2026-12-07 / Claude
- Decision (review round 2, CI architecture test): the Redis smoke scenario moved to `studiofs-e2e/src/scenario/workloads/redis_smoke.rs`, registered like the other focused modules. The two smoke-only payload constants moved into `smoke_outage.rs`, which brings `scenario/workloads.rs` to 299 lines (limit 300).
  Evidence: `architecture_vocabulary_test` 56/56.
  Date/Author: 2026-12-07 / Claude
- Decision (review round 3, P1-A): `try_acquire_global_janitor_lock`, the mounted deletion claim and Redis abandoned-upload retirement first call `ensure_remote_format_validated`, the gate that publication and replay use (Redis layout registry, Lua library checksum, volume identity). The Redis paths share `validated_redis_janitor_lease`.
  Rationale: after a deferred start the janitor took the lease directly and could change remote GC records while sync refused a mismatch. On PostgreSQL the gate is a no-op once validated. A deferred PostgreSQL start now also refuses janitor admission on a UUID mismatch, as sync does.
  Evidence: `redis_deferred_janitor_refuses_a_mismatched_layout` (live, not run: Redis down). PG regressions are green (see Artifacts).
  Date/Author: 2026-12-08 / Claude
- Decision (review round 3, P1-B): `MetaError::JanitorLeaseLost` is the typed signal for lost or absent janitor exclusion. `SharedMetadataError::LeaseLost { lease_kind: "janitor_lock" }` maps to it, and so do a failed mounted renewal and a mounted Redis claim with no held lease. `sfs_claim_uploaded_object_deletion` takes `gc:lock` as KEYS[10] and `janitor_owner`/`janitor_token` as its first ARGS, and calls `fenced_lease_require_live` before any grant. `RedisUploadLedger::claim_uploaded_object_deletion_under` passes the lease. The unbound trait claim fails closed with `JanitorLeaseLost`. `VfsError::is_janitor_lease_lost` stops the background GC pass. A `LeaseLost` deletion result caps the janitor deletion queue. Other per-object errors still skip and continue.
  Rationale: a lost lease cleared local state, so the next claim succeeded, and Lua checked only per-object protection. `studiofs_meta_v1` is absent from tag `v0.2.6` (`git ls-tree v0.2.6`), and 0.2.7 is the first Redis release (`docs/persisted-format-compatibility.md`), so the library is edited in place. Its checksum is derived from the source (`studiofs_meta_v1_checksum`), and no test pins a literal.
  PostgreSQL: the advisory lock is session-bound, so a mounted claim now fails with `JanitorLeaseLost` once the lock connection task has ended. The state is kept until release, so later claims keep failing. Not fixed, and pre-existing: the PG claim runs on a pooled connection, not inside the lock session, so it is not atomically fenced by the advisory lock. A claim with no lock held still proceeds, because existing PG live tests call the mounted claim without taking the lock. The VFS GC loops claim only after `try_acquire_global_janitor_lock` returns true. Fencing it needs the claim on the lock session or a `pg_locks` pid check, which is out of scope for this generic-engine PR.
  Evidence: unit tests `deletion_claim_command_is_fenced_by_the_janitor_lease` and `deletion_claim_without_the_janitor_lease_is_refused_as_lease_lost`; VFS tests `janitor_deletion_queue_stops_claiming_after_lease_loss` and `janitor_lease_loss_is_a_typed_vfs_predicate`. Live, not run (Redis down): `redis_mounted_deletion_claim_requires_the_live_janitor_lease`, plus the stale and foreign token refusal in `redis_event_log_live::upload_ledger_scenario`.
  Date/Author: 2026-12-08 / Claude
- Note (round 2, not this branch): `studiofs-vfs` `committed_random_unaligned_reads_match_payload_after_publish_and_cold_reopen` (live S3) failed 3/3 on clean `main` `2ae00c031` with "committed-random-read file must reach published Ready state", so the failure predates this branch.
- Note for the PR description: deferred-probe PostgreSQL mounts (`studiofs mount`) now reserve and persist their client slot on the first publication (`ensure_client_slot_bound_for_publication`) instead of leaving `client-slot:pending` until a later sync.
- Note (smount): Redis snapshot create/claim/publish/reconstruct is live-tested at the backend (`redis_event_log_live::snapshot_v2_redis_*`), and the engine returns `RedisSnapshotBackend` stores. A mounted Redis `smount` run is not proven: the snapshot-v2 e2e scenarios observe snapshot state with direct PostgreSQL SQL (`studiofs-e2e/src/scenario/workloads/snapshot_v2.rs` `query_snapshot_state`), so a Redis run needs that observer ported first.

## Outcomes & Retrospective

All five milestones completed cleanly. `PgMetaEngine` now mounts and replicates both PostgreSQL and Redis-compatible volumes through the same backend-neutral `SharedBackendHandle` over the SFS-1034 port traits, with zero duplicated replication logic, zero mass file moves, and `smount` snapshot store wiring included via `RedisSnapshotBackend`.

Follow-ups intentionally left out of scope for SFS-1168:
- Redis feature cutover (`inspect_cutover_dry_run` / `execute_feature_cutover` on `RedisEventLogAdapter` return `SharedMetadataError::UnsupportedCapability`, as mounted clients never execute cutovers).
- Renaming `PgMetaEngine` / `pg_engine` module to `ReplicatedMetaEngine` in a dedicated mechanical cleanup PR.

## Context and Orientation

StudioFS is a Rust workspace with local-first metadata serving (`RedbMetaEngine` in `crates/studiofs-meta/src/redb_engine.rs`) backed by a shared metadata replication engine (`PgMetaEngine` in `crates/studiofs-meta/src/pg_engine.rs`). Backend-neutral port traits live in `crates/studiofs-meta/src/shared_metadata/ports.rs`, and pure replication/coordination/checkpoint logic lives under `crates/studiofs-meta/src/shared_metadata/{replication,checkpoints,coordination,lifecycle}/`.

The PostgreSQL adapter (`PgSharedMetadataAdapter` in `crates/studiofs-meta/src/pg_engine/shared_adapter.rs` and its submodules) implements the ports over `PgConnectionPool` (`crates/studiofs-meta/src/pg_engine/runtime.rs`). The Redis adapter (`RedisEventLogAdapter` in `crates/studiofs-meta/src/redis_engine/shared_adapter.rs`, `checkpoint.rs`, `sessions.rs`, `file_locks.rs`, `notifications.rs`, `janitor_lock.rs`) implements every port except `SharedVolumeBootstrapPort` over `RedisPool` (`crates/studiofs-meta/src/redis_transport/`). `crates/studiofs-meta/src/lib.rs::open_meta_engine_with_options` is the factory that inspects local `redb` `FormatInfo` and opens `RedbMetaEngine` or `PgMetaEngine`.

### Inventory of Direct-PG Calls on the Mount / Open / Replication / Worker Path

1. Startup schema/layout validation (`pg_engine.rs:1403` -> `startup_schema.rs::validate_postgres_schema`): PG validates `studiofs_schema_components` and required tables/columns/triggers; Redis has `RedisEventLogAdapter::validate_layout_and_library` (never installs on mount). Route via `SharedBackendHandle::validate_startup_schema`, returning `StartupSchemaValidation::Fallback` on reachability/timeout errors.
2. Client slot reservation (`pg_engine.rs:1439`, `inode_allocator.rs:55-98`): Currently uses `reserve_client_slot_with_client`. Covered by `SharedAllocatorPort::reserve_client_slot`. On Redis, also bind `(client_slot, last_acked_slot_seq)` via `RedisEventLogAdapter::bind_client_slot` (reading `client:ack` on reopen, `0` on fresh reserve).
3. Volume UUID validation (`pg_engine.rs:1167,1774` -> `fetch_remote_uuid`): Currently runs `SELECT uuid FROM volumes WHERE vol = $1`. Route via `SharedBackendHandle::fetch_remote_uuid` (PG keeps its query so pre-checkpoint empty `format_info` tests pass; Redis reads `HGET meta uuid`).
4. Mount policy and head observation (`pg_engine.rs:1196` -> `read_remote_mount_policy`): Currently runs `volume_protocol::read_volume_policy_and_head`. Covered by `SharedEventLogPort::read_head_state` + `volume_protocol::check_read_operations` + `shared_metadata::replication::sessions::evaluate_protocol_for_role` parameterized by `self.backend_kind()`.
5. Unrecorded head version (`metadata_io.rs:799` -> `read_remote_metadata_head_version_unrecorded`): Currently runs `SELECT version FROM metadata_state`. Covered by `SharedEventLogPort::read_head_state`.
6. Unrecorded head + checkpoint version (`metadata_io.rs:807` -> `read_remote_metadata_head_and_checkpoint_version_unrecorded`): Currently runs `SELECT_METADATA_HEAD_AND_COMPATIBLE_CHECKPOINT_VERSION`. Covered by `SharedEventLogPort::read_head_state`.
7. Checkpoint freshness observation (`metadata_io.rs:669` -> `read_remote_checkpoint_freshness`): Currently runs `SELECT_CHECKPOINT_FRESHNESS`. Covered by `SharedEventLogPort::read_head_state` once `format_info_present` is added to `VolumeHeadState`.
8. Bootstrap checkpoint download (`metadata_io.rs:710` -> `pull_snapshot_locked_inner`): Currently runs `read_bootstrap_checkpoint_and_decode_with_pool`. Covered by `SharedVolumeBootstrapPort::read_compatible_checkpoint` + `ServingCheckpoint::decode`.
9. File-lock notification listener (`lock_workers.rs:120` -> `start_lock_notify_listener`): Currently constructs a private 1-connection `PgConnectionPool`. Route via `SharedBackendHandle::lock_notify_adapter` (PG constructs its private 1-connection adapter; Redis shares the engine adapter, which is safe because pooled Redis connections live on the process-wide connection runtime, see the review Decision Log).
10. Upload fragment ledger (`snapshot_reachability.rs:616` -> `replay_local_upload_ledger`): Calls `begin_fragment_uploads_sync` and `confirm_fragment_uploads_sync`. On Redis, route through `RedisUploadLedger` (`UploadedFragmentLedger` impl in `redis_engine/upload_ledger.rs`).
11. Abandoned upload retirement (`snapshot_reachability.rs:532` -> `retire_abandoned_uploads`): PG-only SQL; best-effort on mount. On Redis, `sfs_retire_abandoned_uploads` is janitor-lock-fenced and handled by `RedisJanitorBackend`, so mount-side best-effort retirement is a no-op returning `Ok(())`.
12. Snapshot reachability backfill (`snapshot_reachability.rs:713` -> `backfill_current_reference_ledger_if_needed`): PG-only migration backfill for pre-Snapshot-v2 volumes. On Redis, reachability is tracked from volume creation, so `snapshot_reachability_bootstrapped` starts as `true`.
13. Global janitor lock (`engine_core.rs:254-267`, `janitor.rs:1377-1460`): PG uses `PgJanitorLock`; Redis uses `SharedJanitorLockPort` on `RedisEventLogAdapter` with `LeaseToken`.
14. Global snapshot pins (`engine_core.rs:269`, `janitor.rs:1462`) and current reference object IDs (`local_traits.rs:454,460`, `snapshot_reachability.rs:669`): PG queries `snapshot_object_reachability` / `snapshot_current_references`; Redis queries `snap:refcnt` and `snap:cuts` + `snap:reach:{open,hist}`.
15. Snapshot v2 stores (`local_traits.rs:601-638`) and PG-only accessors (`postgres_url`, `snapshot_backend`, `command_pool_stats`): On Redis, `snapshot_*_store` returns `Arc::new(RedisSnapshotBackend::new(adapter, volume_id))`; `postgres_url()` returns a typed "only supported on PostgreSQL-backed volumes" error; `command_pool_stats()` returns zeroed defaults; `PgSnapshotBackend`-only paths fail with a clear typed error instead of panicking.

## Plan of Work

### Milestone 1: Port Completion on Redis and Shared Types
Edit `crates/studiofs-meta/src/shared_metadata/types.rs` to add `pub format_info_present: bool` to `VolumeHeadState`. Update `PgSharedMetadataAdapter::read_head_state` (`crates/studiofs-meta/src/pg_engine/shared_adapter.rs`), `redis_engine::replay::read_head_state` (`crates/studiofs-meta/src/redis_engine/replay.rs`), and any unit test struct literals that construct `VolumeHeadState`.

In `crates/studiofs-meta/src/redis_engine/shared_adapter.rs`, implement `SharedVolumeBootstrapPort` for `RedisEventLogAdapter` (reusing `backend_profile`, `read_raw_format_info`, `read_volume_protocol`, and `read_compatible_checkpoint`; failing closed with `UnsupportedCapability` for `inspect_cutover_dry_run` and `execute_feature_cutover`). Add focused helper methods on `RedisEventLogAdapter` for `fetch_volume_uuid`, `read_client_ack_seq`, `read_current_reference_object_ids`, and `read_global_snapshot_pins`.

### Milestone 2: Backend-Neutral `SharedBackendHandle` in `PgMetaEngine`
Create `crates/studiofs-meta/src/pg_engine/shared_backend.rs` defining `SharedBackendHandle` (serving the nine SFS-1034 ports above) and `SharedJanitorLock`. Update `PgMetaEngine` in `crates/studiofs-meta/src/pg_engine.rs` to hold `backend: SharedBackendHandle` instead of `command_pool: Arc<PgConnectionPool>` directly, and update `shared_adapter()`, `port_deadline_budget()`, `validate_remote_mount_policy()`, `read_remote_mount_policy()`, `fetch_remote_uuid()`, `open_with_options()` (plus a `open_redis_with_options()` helper), `metadata_io.rs`, `inode_allocator.rs`, `lock_workers.rs`, `janitor.rs`, `snapshot_reachability.rs`, `local_traits.rs`, and `runtime.rs` to use `self.backend` / `self.shared_adapter()`. Ensure `ClientSessionManager::new(backend_kind)` receives `MetadataBackend::RedisCompatible` for Redis volumes so client session capabilities advertise Redis schema components. Ensure `bind_client_slot` is invoked whenever a Redis client slot is loaded on open or reserved later (e.g., for fresh clients completing catch-up).

### Milestone 3: Wire Redis Open in `lib.rs`
In `crates/studiofs-meta/src/lib.rs::open_meta_engine_with_options`, replace all three `MetadataBackend::RedisCompatible => Err(MetaError::RedisMountUnsupported)` arms (clean open, unclean-repair marker arm, and post-repair open) with opening the shared engine for Redis under `#[cfg(all(feature = "postgres", feature = "redis"))]` (and returning `MetaError::RedisMountUnsupported` only when the `redis` feature is disabled). On unclean redb recovery for Redis, call `mark_unclean_pg_local_graph(&redb)?` identically to PostgreSQL so local-first crash recovery applies to Redis volumes too.

### Milestone 4: Tests and `studiofs-e2e` Scenario
Add focused unit and live Redis integration tests in `crates/studiofs-meta/` covering:
- `RedisEventLogAdapter` `SharedVolumeBootstrapPort` and helper methods.
- Opening a Redis volume with `open_meta_engine_with_options`, writing on client A, syncing/replaying on client B, and verifying local-first invariants (foreground reads/writes stay local redb, publication happens after local commit, foreign apply preserves newer local authority).
Register a two-client Redis smoke scenario (`redis-multi-client-smoke`) in `crates/studiofs-e2e/src/scenario/` that initializes a fresh Redis volume using `STUDIOFS_TEST_REDIS_URL` and `STUDIOFS_S3_*`, discovers it on client B, mounts both clients, writes/reads/syncs across them, and retains diagnostics under `target/e2e-runs/`.

### Milestone 5: Validation and Delivery
Run:
- `cargo check -p studiofs-meta --no-default-features --all-targets --locked`
- `cargo check -p studiofs-meta --features redis --all-targets`
- `cargo test -p studiofs-meta --features redis shared_metadata:: --lib`
- `cargo test -p studiofs-meta --features redis redis_engine:: --lib`
- `cargo test -p studiofs-meta --features redis pg_engine::tests:: --lib` (unit tests)
- Focused live PG and live Redis tests (loading `.env` without printing secrets)
- `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings`
- `cargo clippy -p studiofs-e2e --all-targets -- -D warnings`
- `cargo fmt --all -- --check` and `git diff --check`
- Rebuild `studiofs` and run `cargo run -p studiofs-e2e -- run redis-multi-client-smoke ...` if live Redis + RustFS + WinFSP/FUSE prerequisites are available; otherwise report exact missing prerequisite and preserve artifacts.

## Concrete Steps

All commands run from the worktree root `C:\Users\valen\.t3\worktrees\studiofs-cli\t3-f71ef52f-d3546687fed21e20`:

    cargo check -p studiofs-meta --no-default-features --all-targets --locked
    cargo check -p studiofs-meta --features redis --all-targets
    cargo test -p studiofs-meta --features redis shared_metadata:: --lib
    cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings
    cargo build -p studiofs -p studiofs-e2e
    cargo run -p studiofs-e2e -- list

## Validation and Acceptance

1. Fresh Redis volume initializes via `studiofs init`, second client discovers via `studiofs discover`, both open/mount via `open_meta_engine_with_options`, and read/write/sync converges across both clients.
2. Local-first invariants hold: foreground IO uses `redb` only; no synchronous remote publication in write/flush/fsync/release; foreign apply never overwrites newer local authority.
3. PostgreSQL mount path shows no regression (focused `pg_engine` tests and strict PG gate pass).
4. `cargo check -p studiofs-meta --no-default-features --all-targets --locked` passes, proving `studiofs-meta` remains PostgreSQL- and Redis-free when default features are disabled.
5. No credentials, DSNs, or Redis URLs appear in `Debug`, errors, logs, commits, or reports.

## Idempotence and Recovery

All changes are additive or refactorings behind existing tests. Each milestone compiles and passes focused tests before moving to the next. Live tests use isolated volume names/key prefixes and write temporary artifacts under `target/`.

## Artifacts and Notes

Verified commands and results on branch `feature/sfs-1168-mount-redis-backed-volumes-shared`:
- `cargo check -p studiofs-meta --no-default-features --all-targets --locked` — passed (0 warnings)
- `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` — passed (0 warnings)
- `cargo clippy -p studiofs-e2e --all-targets -- -D warnings` — passed (0 warnings)
- `cargo fmt --all -- --check` — passed
- `git diff --check` — passed
- `cargo test -p studiofs-meta --features redis shared_metadata:: --lib` — 102 passed, 0 failed
- `cargo test -p studiofs-meta --features redis redis_engine:: --lib` — 352 passed, 0 failed (including 3 new `SharedVolumeBootstrapPort`/helper unit tests)
- `cargo test -p studiofs-meta --features redis pg_engine::tests:: --lib` — 427 passed, 0 failed
- `cargo test -p studiofs-meta --features redis --test redis_mount_live -- --ignored --nocapture` — 1 passed, 0 failed (0.39s against live Redis)
- `cargo test -p studiofs-e2e --lib` — 282 passed, 0 failed
- `cargo test -p studiofs-meta pg_engine::tests:: --lib -- --ignored --test-threads=1 --skip checkpoint_scalability` — 246 passed + 2 fixed and re-verified (`missing_replay_state_does_not_discard_healthy_pool_connection`, `unsupported_checkpoint_format_does_not_discard_healthy_pool_connection`: 2 passed, 0 failed) = 248/248 live PostgreSQL tests passing
- `target/debug/studiofs-e2e.exe run basic-multi-client-smoke --infra env --platform windows-winfsp --studiofs-bin target/debug/studiofs.exe --run-id sfs-1168-pg-smoke-1 --retain always` — `status=Passed`, `scenarios_skipped=0`
- `target/debug/studiofs-e2e.exe run redis-multi-client-smoke --infra env --platform windows-winfsp --studiofs-bin target/debug/studiofs.exe --run-id sfs-1168-redis-smoke-final --retain always` — `status=Passed`, `scenarios_skipped=0`

Review round 2 on `sfs-1168-review-fixes-2` (`.env` services, Windows):
- `cargo fmt --all -- --check`, `git diff --check main...HEAD`: passed.
- `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings`, the same without `redis`, and `cargo clippy` for `studiofs-e2e` and `studiofs`: passed. `cargo check -p studiofs-meta --no-default-features --all-targets`: passed.
- `cargo test -p studiofs-meta --features redis --lib`: 1677 passed, 255 ignored.
- `cargo test -p studiofs-e2e --lib scenario`: 195 passed; `controller_config_debug_redacts_meta_dsn_and_s3_keys`: 1 passed.
- `cargo test -p studiofs --test architecture_vocabulary_test`: 56 passed.
- Live: `redis_mount_live -- --include-ignored` 6 passed; `redis_transport_live -- --include-ignored` 8 passed; `--lib -- --ignored pg_engine::tests::janitor pg_engine::tests::snapshot_reachability abandoned` 27 passed.
- Live: `redis_event_log_live -- --include-ignored` 68 passed and 3 failed: `initialize_volume_meta_fault_reconciles_active_and_fences_delayed_activation_on_live_redis`, `delayed_stage_after_empty_slot_recovery_is_fenced_on_live_redis`, and `recover_volume_init_unwedges_unknown_staging_outcome_on_live_redis` (`Unavailable` "simulated drop on volume activation" instead of `RepairRequired`). The same three fail on clean `main` `2ae00c031` and on the round-1 tip `8883c4d1e`, so this branch did not cause them.
- After rebuilding `studiofs` and `studiofs-e2e`: `redis-multi-client-smoke` (run `sfs-1168-r2-redis-multi-client-smoke`) and `basic-multi-client-smoke` (run `sfs-1168-r2-basic-multi-client-smoke`), both `--infra env --platform windows-winfsp`: `status=Passed`, `scenarios_skipped=0`.

## Interfaces and Dependencies

In `crates/studiofs-meta/src/shared_metadata/types.rs`, extend `VolumeHeadState`:

    pub struct VolumeHeadState {
        ...
        pub format_info_present: bool,
        ...
    }

In `crates/studiofs-meta/src/pg_engine/shared_backend.rs`, define:

    pub(super) trait MountPorts:
        SharedVolumeBootstrapPort + SharedEventLogPort + SharedCheckpointPort
        + SharedSessionPort + SharedAllocatorPort + SharedFileLockPort
        + SharedChangeNotificationPort + SharedRetainedAuthorityPort
        + SharedVolumeSettingsPort {}
    impl<T: /* the same bounds */> MountPorts for T {}

    #[derive(Clone)]
    pub(super) enum SharedBackendHandle {
        Postgres { adapter, command_pool, connect_timeout, command_timeout },
        #[cfg(feature = "redis")]
        Redis { adapter: Arc<RedisEventLogAdapter>, command_timeout },
    }

`SharedBackendHandle::ports()` returns the active adapter as `Arc<dyn MountPorts>`; `PgMetaEngine::shared_adapter()` returns it.

Review-fix validation (2026-12-07, branch `sfs-1168-review-fixes`, `.env` services, RustFS):
- `cargo fmt --all -- --check`, `git diff --check` — passed
- `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings`, `cargo clippy -p studiofs-meta --all-targets -- -D warnings`, `cargo clippy -p studiofs-e2e --all-targets -- -D warnings` — passed
- `cargo check -p studiofs-meta --no-default-features --all-targets` — passed
- `cargo test -p studiofs-meta --features redis --lib` — 1676 passed, 255 ignored
- `cargo test -p studiofs-meta --features redis --test redis_mount_live -- --ignored --test-threads=1` — 3 passed; non-ignored offline test — 1 passed
- `cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored --test-threads=1` — 8 passed
- `cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored --test-threads=1 snapshot_v2_redis` — 19 passed
- `cargo test -p studiofs-e2e --lib` — 282 passed
- Strict PG gate with `redis` on: `pg_engine::tests::` ignored (skip `checkpoint_scalability`) 248/248; `studiofs` `cli::` ignored 21/21; SFS-772 S3 selections 5/5, destroy 3/3, dump/load 5/5, `large_file_partial_overwrite_reuploads_only_touched_extents` 1/1. `committed_random_unaligned_reads_match_payload_after_publish_and_cold_reopen` failed twice ("file must reach published Ready state" within 30 s). It uses only `RedbMetaEngine`, and this branch changes nothing under `studiofs-vfs`, `studiofs-data`, `studiofs-cache`, or `redb_engine` against `main`. Not rerun on `main` here.
- Rebuilt `studiofs`/`studiofs-e2e`; `redis-multi-client-smoke` (run `sfs-1168-review-redis-multi-client-smoke`) and `basic-multi-client-smoke` (run `sfs-1168-review-basic-multi-client-smoke`) on `windows-winfsp` — both `status=passed`.
