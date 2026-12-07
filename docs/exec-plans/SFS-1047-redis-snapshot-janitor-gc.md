# Port Snapshot v2, encryption, Janitor and GC durable records to the Redis backend (SFS-1047)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It is maintained in accordance with `.agent/PLANS.md`.

## Purpose / Big Picture

StudioFS keeps shared volume metadata in a remote store. PostgreSQL is the shipped store; a Redis-compatible store (crate `studiofs-meta`, Cargo feature `redis`, module `crates/studiofs-meta/src/redis_engine/`) is being built in milestone "03 — Redis backend implementation". The earlier issues delivered event publication and replay (SFS-1043), checkpoints (SFS-1044), fenced leases and a maintenance probe (SFS-1045), and Pub/Sub hints (SFS-1046). A Redis-backed volume still lacks every durable record that snapshots, encryption key storage, recoverable trash retention and payload garbage collection (GC) need, so it would be a reduced-feature filesystem. After this plan the Redis adapter implements the same backend-neutral ports the PostgreSQL engine implements, with the same safety rules: a payload object is never deleted while a snapshot cut or a live reference can still reach it, destructive maintenance is fenced by the volume maintenance epoch (SFS-1016), and every queue is processed in bounded batches without scanning the keyspace.

Selecting Redis from the CLI (`MetadataBackend::Redis`, `studiofs format/mount/snapshot/janitor` wiring) is SFS-1048 and is out of scope. This plan is demonstrated by unit tests with fake transports and by live tests against a disposable `redis:8.0.3` container (see Validation).

## Orientation

The Redis adapter type is `RedisEventLogAdapter` (`redis_engine/mod.rs`). Every durable mutation is one Lua function in `redis_engine/lua/studiofs_meta_v1.lua`, registered with `redis.register_function`, called through `FCALL` from a Rust builder in a feature module (pattern: `janitor_lock.rs` — a `*_cmd` builder over `fcall()` from `lua_library.rs`, a strict `decode_*_reply` matching `ok`/`dup`/`busy`/`err` tags, and errors mapped by `mapped_refusal` in `lua_library.rs`; unknown replies fail closed as `SharedMetadataError::Integrity`). A Lua function first validates, then writes; a refusal writes nothing. Lua never calls `PUBLISH`. Grants are confirmed with `WAITAOF 1 0` (`execute_fcall_waitaof` in `transport.rs`) before they are reported. All time decisions use `redis.call('TIME')` inside the script. Keys are built in `redis_engine/keyspace.rs` (`VolumeKeys`), all share the hash tag `{v:<id>}`, and every new key must also be added to the teardown list (test `operation_keys_are_subset_of_teardown_list_and_hash_tagged`). The Lua library is loaded with non-replacing `FUNCTION LOAD`, and its checksum is recorded in the layout, so a Lua change is fine during this pre-release milestone (no deployed Redis volumes exist yet; see Decision Log).

The design reference is `docs/architecture/redis-metadata-keyspace-protocol.md`: §3.2 A (crypto keys), §3.2 E (trash authority), §3.2 G (snapshot keys), §3.2 H (GC keys), §4.6 (port-to-function mapping), §4.7 (leases, fencing, the writer contract for the maintenance-probe indexes `snap:cleanup:lease_exp` and `gc:uploads:lease_exp`). The generic fenced single-flight lease helpers `fenced_lease_*` in the Lua library (section `SFS-1045 WU2`) must be reused for creation, cleanup, policy-evaluator and per-object deletion leases; do not write a second lease algorithm.

The PostgreSQL reference implementations are the behavioural contract: `pg_engine/snapshot_jobs.rs`, `snapshot_control.rs`, `snapshot_policy.rs`, `snapshot_mount_leases.rs`, `snapshot_cleanup.rs`, `snapshot_reachability.rs`, `janitor.rs`, `retained.rs`, `admin.rs`. Port traits live in `snapshot_ports.rs` (`UploadedFragmentLedger`, `SnapshotJobStore`, `SnapshotCleanupStore`, `SnapshotMountStore`, `SnapshotPolicyStore`, `SnapshotSourceReader`), `shared_metadata/lifecycle/snapshot_policy.rs` (`RemoteSnapshotBackend`, the detached handle used by `smount` and the snapshot CLI), `janitor.rs` (`JanitorRemoteBackend`), `shared_metadata/ports.rs` (`SharedRetainedAuthorityPort`), and `shared_metadata/replication/retained.rs` (`apply_retained_lifecycle_sweep`, pure retention logic). "Do not clone PG policy logic" means: reuse the pure functions in `shared_metadata/` (policy evaluation, retention decisions, lease policy in `coordination/leases.rs`) and only implement storage in Redis.

## Milestones

Work is split into work units (WU). Each WU is independently verifiable, lands as its own commit(s), and is implemented in its own git worktree when run in parallel; Lua and `keyspace.rs` conflicts are resolved at integration by keeping both sides (sections are appended per WU, registration lines are appended at the end of the Lua file).

WU1 — Volume crypto key records and identity verification. `initialize_volume` in `redis_engine/bootstrap.rs` accepts the validated `VolumeIdentityProvisioning` (from `validate_volume_crypto_provisioning`, `shared_metadata/lifecycle/crypto.rs`) and, in the same staging/activation protocol as `format_info`, writes `crypto:keys` (`<key_id> -> JSON {"algorithm","key_material_b64","state":"active"}`) plus `meta` fields `encryption_enabled`, `encryption_format_version`, `active_crypto_key_id`. Existing key material is never overwritten (HSETNX semantics; a different existing value refuses with an integrity error). A read function returns the active key record for verification and the Rust type keeps a redacting `Debug`. Acceptance: unit tests prove the command shape, no-overwrite, redaction in `Debug` and in rendered errors; a live test initializes an encrypted volume and reads the key back.

WU2 — Recoverable trash retention on Redis. Implement the Redis equivalents of `seed_retained_authority` (used by `load`) and `run_retained_lifecycle_once` by driving the pure `apply_retained_lifecycle_sweep` with Redis reads of `trash:auth` and bounded writes, plus the pruners `sfs_prune_receipts` (≤ 256 receipts from `receipts`/`receipts:ver`) and `sfs_prune_trash_orphans` (≤ 1,024 finalized orphans from `trash:auth`), each checking `meta.state == "active"` and the SFS-1016 maintenance fence exactly like `sfs_prune_event_log`. Acceptance: unit + live tests show expiry/settle/orphan finalize and that a stale maintenance epoch writes nothing.

WU3 — Publication-side reachability and the upload ledger. Extend `sfs_publish_event_batch` to co-commit O(delta) reachability (`snap:iref`, `snap:refcnt`, `snap:reach:open`, `snap:reach:hist`, `snap:reach:batches`, `gc:cand` on 1→0) as specified in §3.2 G, keyed to the batch version, idempotent per batch. Implement `UploadedFragmentLedger` for the adapter with `sfs_frag_upload_*`, `sfs_frag_reconcile_*`, `sfs_claim_uploaded_object_deletion`, `sfs_finish_uploaded_object_deletion`, `sfs_advance_watermark` over `gc:uploads`, `gc:frags`, `gc:reconcile_cur`, `watermarks`, maintaining `gc:uploads:lease_exp` atomically, never reviving `delete_pending`, and keeping the upload watermark monotonic (non-regression, never deleted except by volume destroy). Acceptance: unit + live tests: reference add/remove opens/closes intervals, replaying the same batch is a no-op, a reference to a `delete_pending` object is refused with `PAYLOAD_PUBLICATION_FENCED`, watermark regression is refused.

WU4 — `JanitorRemoteBackend` for Redis. Lock methods delegate to the existing `SharedJanitorLockPort` (`janitor_lock.rs`). `sfs_claim_object_deletions` (10 keys per §4.6) performs the SFS-1016 fence and the atomic O(batch) pin check (`cut_version >= start && (end is none || cut_version < end)` against `snap:cuts` and live `snap:mounts`) before moving objects to `delete_pending` with an incremented `reconcile_fence`; `sfs_settle_object_deletions`, `sfs_prune_deletion_fences` (≤ 1,024), `gc_candidate_page` over `gc:cand`, sweep checkpoints in `gc:sweep`, `retire_abandoned_uploads`, `check_eligibility`, `validate_protection`, `verify_payload_gc_schema` (layout check). Wire `open_janitor_remote_backend` only behind a constructor the SFS-1048 CLI will call; no CLI change. Acceptance: the existing `InMemoryJanitorBackend` scenarios rerun against Redis live; a claim on a pinned object returns it as protected; a stale epoch claims nothing.

WU5 — Snapshot catalog, creation jobs, sources, proofs and the detached backend. `sfs_snap_capture_cut` (reads `meta.version`, writes `snap:cat`, `snap:cuts`, `snap:src`, `snap:src_floor` atomically), `sfs_snap_job_*` on `fenced_lease_*` (`snap:jobs`, `snap:jobs:q`), `sfs_put_snapshot_proofs`, artifacts in `snap:art`/`snap:art:att`, and a Redis `RemoteSnapshotBackend` implementing `SnapshotJobStore` + `SnapshotSourceReader` + `SnapshotPolicyStore` + `SnapshotMountStore` + `create_snapshot_v2`/`delete_snapshot_v2`/`validate_snapshot_volume_context`, including `list_catalog` (no "unsupported" default). Acceptance: create → claim → publish_ready → list/load matches the PG contract; crash between claim and publish resumes via lease expiry; `sfs_prune_event_log` respects `snap:src_floor`.

WU6 — Snapshot cleanup, mount leases and policies. `sfs_snap_cleanup_*` (SFS-1016 fence, refuses while any live `snap:mounts` lease exists, maintains `snap:cleanup:lease_exp`, `deleting -> deleted` transition fenced), `sfs_snap_mount_*` (per-mount fencing token, only `ready` snapshots), `sfs_snap_policy_*` (generation CAS, evaluator lease, slot map; evaluation logic reused from the shared policy module). Acceptance: delete of a mounted snapshot waits; cleanup continues after restart; policy slot evaluation is idempotent.

WU7 — Integration, documentation and reviews. Merge WUs, update the protocol doc (§3.2, §4.6 "implemented" markers, §6.2), `docs/local-first-validation-matrix.md` rows, run the focused gates, two adversarial reviews, fix findings.

## Progress

- [x] (2026-12-07) Read SFS-1047 and its 2026-12-04 addendum; mapped port traits, PG implementations and Redis gaps with four read-only scouts.
- [x] (2026-12-07T09:38Z) WU1 crypto key records. `sfs_activate_volume` (now 4 KEYS) commits `crypto:keys` and `meta.encryption_enabled` / `encryption_format_version` / `active_crypto_key_id` atomically with `meta`; `read_active_crypto_key` verifies the active record. Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 280 passed, 1 failed (pre-existing CRLF checkout issue, see Surprises); `cargo clippy ... -D warnings` clean; `cargo test ... --test redis_event_log_live -- --ignored crypto --nocapture` 1 passed against a disposable Docker Redis.
- [x] (2026-12-07T10:10Z) WU2 retained lifecycle and pruners. New `redis_engine/retained.rs`: `sfs_seed_trash_authority` (load seed, identical-record idempotence, ≤ 4,096 per call), `sfs_prune_receipts` (≤ 256), `sfs_prune_trash_orphans` (≤ 1,024), both behind the shared SFS-1016 `maintenance_fence` and `prune_safe_ceiling` helpers factored out of `sfs_prune_event_log`; the Redis lifecycle sweep drives `apply_retained_lifecycle_sweep` and, like PostgreSQL, writes nothing shared. Evidence: live `--ignored retained` 2 passed.
- [x] (2026-12-07T10:40Z) Integration of WU1–WU3 on the feature branch. Lua conflicts: both WUs refactored `take_caps`/`maintenance_fence`; kept the WU3 signature (`take_caps(c)` reads the count, `maintenance_fence` accepts a nil epoch and returns the epoch) and the WU2 `prune_safe_ceiling`. Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 298 passed, 0 failed; `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` clean; `cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored` 50 passed, 0 failed (disposable `redis:8.0.3`).
- [x] (2026-12-07T09:52Z) WU3 publication reachability and upload ledger. Reachability co-commit already lived in `sfs_publish_event_batch`; this WU adds the `UploadedFragmentLedger` implementation (`RedisUploadLedger`, bound to one volume) over `sfs_frag_*`, `sfs_claim_uploaded_object_deletion`, `sfs_finish_uploaded_object_deletion`, `sfs_advance_watermark`, and the `gc:uploads:open` reconcile index. Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 284 passed, 1 failed (the `file_locks` prune-floor test, pre-existing and CRLF-dependent); `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` clean; `cargo fmt --all -- --check` clean; live `--ignored upload` 2 passed and `--ignored reach` 1 passed against a disposable `redis:8.0.3` container (Docker 29.9.3).
- [x] (2026-12-07T10:20Z) WU4 Redis `JanitorRemoteBackend`. New `redis_engine/janitor_backend.rs` (`RedisJanitorBackend`, one volume) implements every `JanitorRemoteBackend` method over seven new `studiofs_meta_v1` functions (`sfs_janitor_protection`, `sfs_gc_candidate_page`, `sfs_claim_object_deletions`, `sfs_settle_object_deletions`, `sfs_prune_deletion_fences`, `sfs_retire_abandoned_uploads`, `sfs_save_sweep_checkpoint`); the lock delegates to `SharedJanitorLockPort`. The WU3 claim now also enqueues `gc:cand` (9 keys). Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 306 passed, 0 failed; `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` clean; `cargo fmt --all -- --check` clean; live `--ignored janitor` 6 passed and `--ignored upload_ledger` 1 passed against a disposable `redis:8.0.3` container (Docker available).
- [x] (2026-12-07T10:33Z) WU5 snapshot catalog/jobs/sources/proofs and detached backend. Partial: `sfs_snap_*` capture, claim, renew, release, retry, fail, publish_ready, proofs, delete, catalog read and page are implemented in Lua and `redis_engine/snapshots/`; `RedisSnapshotBackend` implements the job, source and remote-backend traits. Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 309 passed, 0 failed; `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` clean; live `--ignored snapshot` 4 passed (create/claim/follow/publish_ready/list, delete idempotence, expired-lease takeover with stale-token refusal). Closed 2026-12-07T10:33Z: live `snapshot_v2_redis_reconstruct_{empty_volume,populated}_cut_excludes_later_events` (checkpoint plus cut, reconstruct into a tempdir, post-cut directory absent), `snapshot_v2_redis_source_floor_bounds_prune_until_member_removed` (floor stops at 6, advances to 9 after a direct ZREM of the snapshot floor member) and `snapshot_v2_redis_crash_resume_publishes_ready_exactly_once` (expired claim taken over, stale publish refused, catalog holds one Ready entry, no re-claim). The policy and mount stores remain a temporary WU6 seam, outside WU5 acceptance.
- [ ] (2026-12-07T10:20Z) WU5 snapshot catalog/jobs/sources/proofs and detached backend. Partial: `sfs_snap_*` capture, claim, renew, release, retry, fail, publish_ready, proofs, delete, catalog read and page are implemented in Lua and `redis_engine/snapshots/`; `RedisSnapshotBackend` implements the job, source and remote-backend traits. Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 309 passed, 0 failed; `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` clean; live `--ignored snapshot` 4 passed (create/claim/follow/publish_ready/list, delete idempotence, expired-lease takeover with stale-token refusal). Open: no live scenario yet for `reconstruct` (source materialisation) or for `sfs_prune_event_log` respecting `snap:src_floor`; the policy and mount stores were a temporary WU6 seam, removed in WU6.
- [x] (2026-12-07T10:51Z) WU6 cleanup, mount leases and policies. New `redis_engine/snapshot_leases.rs` (cleanup claim, renew, release and finalize; mount acquire, renew, release and active check) and `redis_engine/snapshot_policy.rs` (policy set, load and cancel; evaluator claim, renew and release; idempotent `evaluate_due_slot`). The WU5 seam is removed. Lua: 15 `sfs_snap_*` functions in `studiofs_meta_v1.lua`; `sfs_snap_delete` and `sfs_snap_job_publish_ready` now maintain `snap:cleanup:q`, and publish advances `latest_completed_ms`. Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 327 passed, 0 failed; `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` clean; `cargo fmt --all` applied; `cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored snapshot --nocapture` 11 passed, 0 failed (3 WU5 and 8 WU6 scenarios against a disposable `redis:8.0.3` container, no skip notes).
- [ ] WU7 integration, docs, reviews.
- [ ] (2026-12-07T11:14Z) WU7 review fixes (lead finishes WU7). Fixed, each with a test:
  (1) `sfs_snap_delete` runs the SFS-1016 maintenance fence first (6 KEYS, capabilities as ARGV); a refused delete writes nothing. Live `snapshot_v2_redis_delete_refused_by_maintenance_fence_writes_nothing`.
  (2) Cleanup claim pages through up to 256 candidates and rescores skipped ones; a mount release of a deleting snapshot moves it back to now. Live `snapshot_v2_redis_blocked_cleanup_head_does_not_stall_later_claims` (65 queued, 64 mounted: the 65th is claimed in one call); the existing `snapshot_v2_redis_delete_waits_for_mount_release_and_pins_cut` still passes.
  (3) Evaluate refusals `SNAP_POLICY_NONE` / `SNAP_POLICY_STALE` map to `NoPolicy` in both branches. Unit `cancelled_or_replaced_policy_between_load_and_evaluate_is_no_policy`.
  (4) `RedisJanitorBackend::settle_object_deletions` refuses `UnsafeToDelete` without the lock. Live `janitor_backend_protects_referenced_and_pinned_objects_and_fences_settlements`.
  (5) Receipt and trash-orphan pruners removed from Lua, Rust, unit and live tests; protocol doc §3.2 E, §4.6, §6.2 mark them deferred; Decision Log entry added.
  (6) Seed chunks at most 4,096 records per `FCALL`. Unit `seed_chunks_records_into_calls_of_at_most_the_script_cap`.
  (7) `initialize_volume` derives `encryption_enabled` from `VolumeIdentityProvisioning` (set from `EncryptionConfig::enabled`); the parameter and its `too_many_arguments` expect are gone. Unit `initialize_volume_takes_the_encryption_flag_from_the_config`.
  Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine` 329 passed, 0 failed; `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` clean; `cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored` 68 passed, 0 failed (disposable `redis:8.0.3`); `cargo fmt --all` applied; `git diff --check` clean. The Lua library loads in every live scenario. Not done: red-first runs for items 1, 2 and 4 (new tests were written with their fixes and pass; the pre-fix failure was not captured).

## Surprises & Discoveries

- Observation: there is no `RedisMetaEngine`; the Redis entry point is `RedisEventLogAdapter`, and `schema::MetadataBackend` has only `RedbLocal` and `Postgres`.
  Evidence: `crates/studiofs-meta/src/schema.rs` `enum MetadataBackend`; `lib.rs` `open_janitor_remote_backend` and `open_remote_snapshot_backend` have no Redis arm.
- Observation (corrected by WU3): `sfs_publish_event_batch` already co-commits reachability (`snap:iref`, `snap:refcnt`, `snap:reach:*`, `gc:cand`) in Lua; the initial grep only searched `publish.rs`. The upload-ledger, snapshot catalog/lease and Janitor claim keys had no writers.
  Evidence: `grep -n "reach" redis_engine/publish.rs` returns nothing.
- Observation (WU1): the plan file was absent from this worktree's branch and lived only on `feature/sfs-1047-port-snapshot-v2-encryption-janitor-and-gc`; its commit was cherry-picked onto the WU1 branch so the Progress line could be updated.
- Observation (WU1): `base64` 0.22 was in `Cargo.lock` only transitively; it is now an optional direct dependency gated by the `redis` feature (no new crate version).
- Observation (WU1): `block_size` is validated but not persisted to Redis `meta`, because the protocol doc §3.2 A field list does not include it. PG `volumes.block_size` is the only persisted copy.
- Observation (WU1): `prune_script_raises_the_floor_before_deleting_records` (file_locks tests) fails on this machine. The test searches the Lua source for `"\nend\n"`, but the working tree is CRLF (index is LF, `core.autocrlf` on Windows), so the search cannot match. This predates WU1 and the function body is not changed by WU1. Root cause, fixed at integration: `.gitattributes` had no rule for `*.lua`, so a Windows build embedded CRLF Lua and its `studiofs_meta_v1_checksum` differed from a Linux build of the same commit; a second-platform client would fail closed on the layout check. `*.lua text eol=lf` now pins the bytes.
- Observation (WU4): Redis rejects a library whose main chunk declares more than 200 top-level locals (`ERR Error compiling function: ... main function has more than 200 local variables`); the redacted Rust error hides it. The WU4 validators and helpers live in one table `J` to stay under the limit. Check with `redis-cli -x FUNCTION LOAD REPLACE < studiofs_meta_v1.lua` against `redis:8.0.3` after any Lua edit.
- Observation (WU4): a Janitor claim refuses an `uploaded` or `uploading` object as protected, because it is in flight, not because it is referenced. Tests must use `published` for a claimable object.
- Observation (to verify in WU1): `FormatInfo.encryption` (`EncryptionConfig`) derives `Serialize` without a skip, so `format_info` JSON stored by both backends contains `volume_master_key`. Both backends treat `format_info` as secret-bearing (protocol doc §3.2 A); this plan does not change that contract.

- Observation (WU5): `sfs_snap_delete` marks the snapshot `deleting` and drops it from the job queue, but does not remove its `snap:src_floor` or `snap:cuts` members, so a deleted snapshot keeps pinning pruning until a later cleanup removes them. The prune test removes the floor member with a direct ZREM; WU6 cleanup must remove both members.
- Observation (WU5): reconstruct needs real serving-checkpoint bytes (`RedbMetaEngine::export_serving_checkpoint_bytes`), because `decode_snapshot_source` rejects filler bytes. The existing `snapshot_source` fixture (`pattern_bytes`) is valid only for capture, claim and prune tests. No production bug was found by the reconstruct, prune-floor or crash-resume scenarios.

## Decision Log

- Decision: Implement ports on `RedisEventLogAdapter` and leave backend selection to SFS-1048.
  Rationale: SFS-1048 owns `MetadataBackend` and CLI lifecycle wiring; adding the enum here would ship a half-wired backend.
  Date/Author: 2026-12-07 / agent.
- Decision: Edit the `studiofs_meta_v1` Lua library in place rather than versioning a new library.
  Rationale: Redis volumes are not yet selectable (SFS-1048), so no deployed volume has the old checksum; the 0.2 client-support window applies to released formats only.
  Date/Author: 2026-12-07 / agent.
- Decision (WU5): `SnapshotPolicyStore` and `SnapshotMountStore` were a temporary seam that returned permanent `redis_snapshot_policy_pending` / `redis_snapshot_mount_pending` refusals; removed in WU6. The cleanup and mount ports now live in `redis_engine/snapshot_leases.rs`, and the policy port in `redis_engine/snapshot_policy.rs`.
  Rationale: WU5 owns the catalog, jobs and sources; policy and mount leases belong to WU6.
  Date/Author: 2026-12-07 / agent.
- Decision (WU5): The snapshot cut is the metadata head at capture time (`meta.version`), and the source checkpoint version must be at or below it. Lease tokens are the `fenced_lease_*` tokens, incremented on every takeover; a stale token is refused for renew, release, retry, fail and publish.
  Rationale: Matches the PostgreSQL `create_snapshot_v2` cut semantics and reuses the existing fence, so no second lease mechanism is introduced.
  Date/Author: 2026-12-07 / agent.
- Decision (WU5): A snapshot source checkpoint is pinned against reaping by a `+inf` member `"<gen>:snap:<id>"` in `chk:readers`, not by changing the reap code, which stays with WU4.
  Rationale: Keeps the checkpoint writer untouched and leaves the janitor and GC claim code alone.
  Date/Author: 2026-12-07 / agent.
- Decision: Implementers for each WU are Haiku 5.5 subagents in separate worktrees (user request, 2026-12-07); integration and review by the lead agent.
  Date/Author: 2026-12-07 / agent.
- Decision: Redis deletion claims on an object with no ledger row return `Claimed` (creating a `delete_pending` row), where the redb engine returns `Untracked`.
  Rationale: The Lua claim cannot distinguish a never-begun object from a settled one without the same row, and the claim still refuses every referenced, pinned, uploading, or live-leased object. Granting a fence is the conservative choice; the caller then deletes only remote bytes, and a later publish or begin is refused by `delete_pending`/`deleted`.
  Date/Author: 2026-12-07 / agent.
- Decision: `UploadedFragmentLedger` is synchronous, so `RedisUploadLedger` runs each Redis call on a scoped thread with its own current-thread runtime (`run_sync`).
  Rationale: The port has no async form and must not nest a runtime in the caller's. The caller's worker thread blocks for the call; live tests therefore use a multi-thread runtime with `block_in_place`. A later async port should replace this bridge.
  Date/Author: 2026-12-07 / agent.
- Decision: `RedisUploadLedger` carries the volume id that `RedisEventLogAdapter::upload_ledger(volume_id)` binds, and rejects entries for another volume.
  Rationale: `UploadedFragmentLedger` has no volume parameter, but every Lua key is volume-scoped.
  Date/Author: 2026-12-07 / agent.
- Decision: Add the `gc:uploads:open` ZSET (20-digit zero-padded member, score 0) as a reconcile index, documented in protocol §3.2 H.
  Rationale: `gc:uploads` is a HASH and cannot be paged without a full scan. The index is maintained in the same script as `gc:uploads`. Reconcile leases are not indexed in `gc:uploads:lease_exp`, which stays deletion-only per protocol §4.7.1.
  Date/Author: 2026-12-07 / agent.
- Decision: Retryable reconcile settlement on an `uploading` object keeps it `uploading` and sets `next_retry_at_ms`; the claim script gates every claimable state on that deadline.
  Rationale: This matches the PostgreSQL ledger (`snapshot_reachability.rs`). The first draft gated only `retry_wait`, so a failing remote proof would be re-claimed immediately; a live test caught it and the claim was corrected.
  Date/Author: 2026-12-07 / agent.
- Decision: Begin refuses a fragment whose counter is below its namespace's payload watermark (`PAYLOAD_PUBLICATION_FENCED`), and `deleted` is terminal after a successful remote deletion.
  Rationale: The protocol forbids reviving settled payload; the watermark and terminal state are the two fences that keep a late upload from re-creating deleted bytes.
  Date/Author: 2026-12-07 / agent.
- Decision: Reachability co-commit remains O(objects referenced by the inode), not strictly O(delta), and `snap:reach:batches` is not yet pruned.
  Rationale: Per-inode work is bounded by the inode's own object list, and pruning the batch index needs the snapshot-retention cut that WU5 owns. Both are deferred, not forgotten.
  Date/Author: 2026-12-07 / agent.
- Decision (WU4 deviation): `sfs_claim_object_deletions` takes `gc:uploads:lease_exp` and `snap:refcnt` in place of the `gc:fences` and `watermarks` keys listed in protocol §4.6.
  Rationale: The claim must index its lease for the maintenance probe and must read the reference count; `gc:fences` and `watermarks` are written by settlement and prune, which own them.
  Date/Author: 2026-12-07 / agent.
- Decision (WU4 pin set): the Redis pin check does not read `snap:mounts`. It pins on any `snap:cuts` score inside an object's interval, which is a superset of the PostgreSQL `SNAPSHOT_PIN_QUERY`.
  Rationale: PostgreSQL pins a cut only while its snapshot is creating, ready, or deleting with a live mount lease. A superset is GC-safe. WU5/WU6 must keep a cut in `snap:cuts` for as long as any of those states holds, and must not remove it while a mount lease is live; WU6 has to test this.
  Date/Author: 2026-12-07 / agent.
- Decision (WU4 deferral): a protected candidate's `gc:cand` score moves to `now + 60000` ms with `ZADD XX`, and the candidate page does not backfill.
  Rationale: The PostgreSQL 60 s deferral becomes a score change, so the head of the queue moves on. Every delete_pending transition enqueues in Redis, so no legacy backlog exists to backfill; the `backfill` argument is accepted and ignored.
  Date/Author: 2026-12-07 / agent.
- Decision (WU4 lock lifetime): `RedisJanitorBackend` keeps local `held_until` (`T_start + ttl - renew`) and `renew_after` (`T_start + renew`) deadlines, and renews inside each protected call.
  Rationale: Protocol §4.7.2 requires the renewal margin to equal the renewal interval, so a write cannot start after the server lease may have lapsed.
  Date/Author: 2026-12-07 / agent.
- Decision (WU4 settlement, WRONG, corrected in WU7): the WU4 entry said settlement needs no Janitor lock and matches PostgreSQL. That was incorrect. PostgreSQL `settle_object_deletions` (`pg_engine/janitor.rs`) refuses with `UnsafeToDelete` when the janitor lock is not held, and `RedisJanitorBackend::settle_object_deletions` now calls `live_lease()` first and refuses the same way (live scenario `janitor_backend_protection_scenario`, run by `janitor_backend_protects_referenced_and_pinned_objects_and_fences_settlements`, covers the refusal).
  Rationale: The claim fence still guards each settlement, but the lock is the volume-wide Janitor ownership that PostgreSQL also requires, so a peer without the lock must not settle.
  Date/Author: 2026-12-07 / agent.

- Decision (WU6): An expired cleanup lease leaves its `snap:cleanup:lease_exp` member in place until a claim replaces it or a release or finalize removes it. The maintenance probe reads only members scored above `now`, so a lingering member never blocks cutover.
  Rationale: No writer runs at expiry, and §4.7.5 already says the probe ignores expired members. A background sweep would add a writer for no safety gain.
  Date/Author: 2026-12-07 / agent.
- Decision (WU6): The Rust policy module decides each slot (`latest_due_slot`, `next_snapshot_policy_wake`). `sfs_snap_policy_evaluate` checks the generation and the evaluator lease, then writes the slot once; a repeat follows the recorded slot instead of capturing again.
  Rationale: Reuses the shared policy logic rather than copying PostgreSQL's evaluator into Lua. Idempotence comes from the slot map, so a retried or raced evaluation cannot create a second snapshot for the same slot.
  Date/Author: 2026-12-07 / agent.
- Decision (WU6): The stale-epoch live scenario advances `meta.publication_epoch` with a direct `HINCRBY`, because the Redis backend has no Rust writer for the SFS-1016 maintenance transition yet.
  Rationale: The test needs only the epoch change that the cleanup scripts observe. The real transition belongs to the cutover (SFS-1048).
  Date/Author: 2026-12-07 / agent.

- Decision (WU7): Receipt and trash-orphan pruners are deferred, not implemented. `sfs_prune_receipts` and `sfs_prune_trash_orphans` (WU2) are removed from the Lua library, the Rust builders and the tests.
  Rationale: PostgreSQL never deletes `trash_entry_authority` or publication receipts in production. An age-only orphan rule can drop authority that a client's unsettled purge still needs. `sfs_seed_trash_authority`, the retained sweep and the shared `maintenance_fence` and `prune_safe_ceiling` helpers stay (the last two are used by `sfs_prune_event_log`). Protocol doc §3.2 E, §4.6 and §6.2 mark the pruners as deferred.
  Date/Author: 2026-12-07 / agent.
- Decision (WU7): `sfs_snap_delete` runs the SFS-1016 `maintenance_fence` first, with the same inputs as the cleanup claim (the maintain capabilities; the epoch is read in-script, as in PostgreSQL `fence_maintenance`). A refusal writes nothing.
  Rationale: Matches `request_snapshot_delete_in_transaction`. The caller has no epoch to pass, so an epoch-mismatch test does not apply to delete; the live test covers the capability refusal.
  Date/Author: 2026-12-07 / agent.
- Decision (WU7): A cleanup claim that skips a candidate for a live mount or creation lease rescores it to `max(now + 1000 ms, blocker expiry)` and pages through up to 256 candidates per claim. A mount release of a deleting snapshot rescores it back to `now` (`ZADD XX`, so a ready snapshot's retention score is untouched).
  Rationale: Without the release rescore, a deleting snapshot stayed hidden until the mount expired after the mount was released. An expired, unreleased mount keeps its expiry score, so it becomes claimable when it expires.
  Date/Author: 2026-12-07 / agent.
- Decision (WU7): Evaluate refusals `SNAP_POLICY_NONE` and `SNAP_POLICY_STALE` return `NoPolicy` with the next poll time, in the skipped and due branches, instead of a permanent error.
  Rationale: The policy was cancelled or replaced between the load and evaluate scripts. PostgreSQL re-reads under `FOR UPDATE` and reports no policy.
  Date/Author: 2026-12-07 / agent.
- Decision (WU7): `seed_retained_authority` sends at most 4,096 records per `FCALL`. A rerun after a partial failure is safe because identical records are idempotent.
  Rationale: Matches the Lua cap; an empty authority still sends one call.
  Date/Author: 2026-12-07 / agent.
- Decision (WU7): `initialize_volume` takes the encryption flag from `VolumeIdentityProvisioning::encryption_enabled`, which `validate_volume_crypto_provisioning` sets from `EncryptionConfig::enabled`. The crypto key record is written whether or not encryption is enabled.
  Rationale: PostgreSQL `create_volume` always inserts the key row; only `encryption_enabled` varies. One source for the flag removes the separate parameter.
  Date/Author: 2026-12-07 / agent.

## Validation

From the repository root:

    cargo test -p studiofs-meta --features redis --lib redis_engine
    cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings
    cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored <wu-filter> --nocapture

The live tests start a disposable `redis:8.0.3` container (Docker required) on a loopback port; they do not use the shared `.env` server. A result reporting `running 0 tests` is not evidence.

## Idempotence and Recovery

Every Lua writer validates before writing, so a refused or retried call leaves no partial state. Ambiguous replies (connection lost after send) are never resent blindly; they are reconciled by a read-only function, as in `janitor_lock.rs`.

## Outcomes & Retrospective

(none yet)
