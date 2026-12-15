# Backend-Neutral Shared Metadata Protocol

> **Status:** Canonical protocol contract for shared metadata ports. Records the
> per-operation invariants for `crates/studiofs-meta/src/shared_metadata/`,
> maps every port method to the current PostgreSQL implementation, answers all
> open questions from [pg-metadata-inventory.md §5.3](./pg-metadata-inventory.md#53-open-questions-for-shared-metadata-ports),
> and defines the primitive requirements for non-SQL backends. See
> [ADR 0019](../adr/0019-backend-neutral-shared-metadata-protocol.md) for the
> design rationale, and
> [redis-metadata-keyspace-protocol.md](./redis-metadata-keyspace-protocol.md)
> ([ADR 0020](../adr/0020-redis-compatible-metadata-keyspace-and-protocol.md))
> for the Redis-compatible keyspace and atomic transaction specification.

## 1. Local-First Boundary

Local `redb` serves foreground metadata reads and writes. Shared metadata
ports are invoked from:

- background workers (`pg-meta-poll`, `pg-meta-chkpt`, `pg-meta-notify`,
  `pg-lock-notify`, `pg-lock-renew`, and their future backend-neutral
  replacements);
- volume bootstrap (`discover`) and explicit `sync_metadata` / `flush_metadata`;
- CLI admin and maintenance commands (`init`, `destroy`, `dump`/`load`,
  `mupdate`, `compatibility`, `umeta`, `volume-settings`, `snapshot`,
  `janitor`, `status`).

Cross-client hard file locks are the existing foreground exception. When
enabled, `flock` acquire and release synchronously wait for the shared backend
within the remote lock command deadline.

## 2. Per-Operation Invariants

Every remote-facing port method accepts `&RemoteCallContext` (`deadline` +
`CancellationToken`), returns `SharedMetadataFuture<'a, T>`, has **no default
method body**, and redacts all backend diagnostics through
`RedactedBackendMessage` (no DSNs, URIs, passwords, tokens, or S3 keys in
`Debug`, `Display`, or logs).

| Port & Method | Atomicity | CAS / Fencing | Monotonicity & Ordering | Durability Point | Deadline & Cancellation | Idempotency Key | Reconnect / Failure Behavior |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `SharedVolumeBootstrapPort::resolve_volume` | Single consistent read of volume + `format_info`. | Read-only; validates volume identity & format version. | N/A (immutable `volume_uuid`). | Remote read; caller validates `FormatInfo`. | Bounded by `ctx.deadline` & `ctx.cancel`. | Pure read (idempotent). | Retryable on `Unavailable` / `DeadlineExceeded`. |
| `SharedVolumeBootstrapPort::read_volume_protocol` | Single consistent read of policy record. | Returns `None` for pre-policy volumes; fail-closed on unknown fields. | `policy.epoch` is monotonic. | Remote read. | Bounded by `ctx`. | Pure read (idempotent). | Mandatory re-read after reconnect before publish/replay (ADR 0018). |
| `SharedVolumeBootstrapPort::inspect_cutover_dry_run` | Read-only evaluation of policy, sessions, available checkpoints, active maintenance, actor capabilities, and local observations. | Reuses `CutoverRequest` and `CutoverDryRunReport`; the report grants no execution authority. | Reports current and prospective epochs. | No mutation. | Bounded by `ctx`. | Pure read. | Refresh observations before retrying; execution rechecks readiness. |
| `SharedVolumeBootstrapPort::execute_feature_cutover` | One atomic readiness recheck, expected-epoch CAS, and policy, fence and audit update for Expand, Migrate, Activate, Deactivate, or Contract. Contract retires the feature on this volume; schema DDL is separate. | Serializes with publication and destructive maintenance. Changes to maintenance requirements require previously admitted maintenance to have drained. | Increments policy epoch once on change; no-op keeps the current epoch. | Server-side commit. | Bounded by `ctx`. | Expected policy epoch. | `PolicyEpochConflict` (→ `ProtocolRejection::EpochConflict`) on stale epoch; `CutoverRefused` on readiness blockers. Reread policy after ambiguous completion. |
| `SharedVolumeBootstrapPort::read_compatible_checkpoint` | Single consistent read of head, prune floor, and newest compatible checkpoint. | Filters by `[min_format..=max_format]`, `[min_schema..=max_schema]`, excluding rejected tuples; cut must be in `[prune_floor, head]`. | Prefers highest `checkpoint_version`, then newest `(format, schema)`. | Remote read; caller verifies SHA-256 and envelope before local import. | Bounded by `ctx`. | Pure read (idempotent). | `NeedCompatibleCheckpoint` if no compatible cut covers `prune_floor`. |
| `SharedEventLogPort::publish_event_batch` | **One atomic multi-record commit**: fence check, receipt check, head bump(s), event append(s), trash authority CAS + receipt insert, ACL projection (if used), payload reachability + `PAYLOAD_PUBLICATION_FENCED` check + GC enqueue, optional watermark advance. | `PublicationFence` (format, write requirement, policy epoch, live session lease + fencing token) checked atomically with version bump; `PAYLOAD_PUBLICATION_FENCED` rejects `delete_pending` objects. | Dense, strictly monotonic per-volume `batch_version` (`+1` per batch); `(batch_version, seq_id)` order; single `client_id` per batch. | Local `redb` synced before remote call; remote commit is the durability point; change notification emitted **only after commit**. | Bounded by `ctx`; cancellation after server commit does not undo commit (self-replay/receipt reconciles). | `retained_publication_digest` (SHA-256) returns prior `last_batch_version` with `deduplicated = true`; ordinary batches are at-least-once and reconciled by self-replay. | On `PolicyEpochStale` / `SessionFenceLost`: refresh session & policy, retry once; on `Unavailable`: keep local journal pending. |
| `SharedEventLogPort::read_head_state` | Consistent snapshot of head, checkpoint freshness, prune floor, and policy. | Read-only. | `head_version`, `checkpoint_version`, `event_log_prune_floor` are monotonic. | Remote read. | Bounded by `ctx`. | Pure read (idempotent). | Retryable on `Unavailable` / `DeadlineExceeded`. |
| `SharedEventLogPort::read_event_page` | Coordinated with event-log pruning (snapshot/lock consistency between `prune_floor` check and page read). | Cursor `< prune_floor` returns `RebootstrapRequired`; structural gap or empty window `< target` returns `ReplayGap`. | Strict `(batch_version ASC, seq_id ASC)`; never splits a `batch_version`; bounded by `max_batches` and `max_response_bytes`, except that the first complete batch is always returned even when it alone exceeds `max_response_bytes` (the page is then marked oversized), so replay always makes progress. | Remote read; caller commits local `redb` + cursor atomically after full page decode. | Bounded by `ctx`. | Pure read (idempotent). | On `RebootstrapRequired`: import compatible checkpoint preserving local overlay; on `Unavailable`: stay `local-ready` degraded. |
| `SharedCheckpointPort::claim_checkpoint_lease` | Atomic single-flight lease upsert/takeover. | Only succeeds if unheld, held by same `owner`, or expired on server clock. | `fencing_token` increments on takeover/expiry; unchanged on live same-owner renewal. | Server-side lease commit. | Bounded by `ctx`. | Safe retry for same `owner`. | `Ok(None)` when another owner holds a live lease; caller defers without duplicating build. |
| `SharedCheckpointPort::release_checkpoint_lease` | Atomic conditional release. | Matches `owner` and `fencing_token`. | N/A. | Server-side lease expiry. | Bounded by `ctx`. | Idempotent. | Best-effort on cancellation; expired lease still fenced by token. |
| `SharedCheckpointPort::publish_checkpoint` | Atomic publication fence and lease checks with checkpoint upsert. | Verifies `PublicationFence` (format, write requirement, policy epoch, live session and token) and live checkpoint `LeaseToken` (owner, token, and server-clock expiry). Pruning superseded encodings additionally checks the maintenance epoch and capabilities atomically with deletion. | `checkpoint_version` strictly advances (unless `format_info` was empty); `publication_generation` increments monotonically. | Server-side checkpoint commit; SHA-256 verified. | Bounded by `ctx`. | A retry at an already published `>= checkpoint_version` is rejected, never reported as a new publication. | `PublicationFenced` on stale publication authority; `LeaseLost` on an expired or superseded checkpoint lease or a superseded version (PostgreSQL cannot tell these apart from the empty upsert result); `CasConflict` is equivalent for backends that can. The shared state machine treats both as a coordination miss. A maintenance policy refusal defers encoding pruning while allowing the fenced upsert. |
| `SharedCheckpointPort::prune_event_log` | Atomic per-batch-group delete + floor advance, serialized against concurrent pruners and coordinated with replay readers. | `MaintenanceFence` (epoch, maintenance capabilities, schema guards) checked server-side; refuses pruning past active snapshot sources. | Deletes the oldest complete `batch_version` groups at or below the safe target, the minimum of the published checkpoint and any retained snapshot source floor. If eligible batches remain, advance to the greater of the old floor and the last deleted batch, or keep the old floor when none were deleted. Otherwise advance to the safe target, with no regression. | Server-side commit. | Bounded by `ctx`. | Bounded to `max_batches` per call; retry continues from durable progress. | `Ok(None)` when nothing is eligible or another pruner holds the exclusion; `MaintenanceFenced` fails closed with nothing deleted. |
| `SharedSessionPort::register_session` | Atomic session insert. | Uses server clock for `heartbeat_at` and `lease_expires_at`. | Initial `fencing_token = 1`. | Server-side commit. | Bounded by `ctx`. | Unique `session_id` per process; conflict is rejected. | Retryable on `Unavailable`. |
| `SharedSessionPort::renew_session` | Atomic conditional update. | Matches `(session_id, owner, fencing_token)`. | Increments `fencing_token` if previously expired on server clock; `policy_epoch` only moves forward (`max`). | Server-side commit. | Bounded by `ctx`. | Caller updates cached `SessionLease` on return. | `LeaseLost` triggers re-registration or read-only fallback. |
| `SharedSessionPort::close_session` | Atomic lease invalidation. | Matches `(session_id, owner)`. | Increments `fencing_token` and expires lease immediately on server clock. | Server-side commit. | Bounded by `ctx`. | Idempotent. | Fences any in-flight publications carrying the old token. |
| `SharedSessionPort::list_sessions` | Consistent read of volume sessions. | Evaluates `active` on server clock. | N/A. | Remote read. | Bounded by `ctx`. | Pure read. | Used by cutover/Activate to report sessions that will be fenced. |
| `SharedSessionPort::prune_expired_sessions` | Bounded delete rechecking expiry on latest row. | Preserves concurrently renewed sessions. | Oldest expired first, capped by `max_sessions`. | Server-side commit. | Bounded by `ctx`. | Idempotent. | Best-effort background hygiene. |
| `SharedFileLockPort::{read,acquire,renew,release}_file_lock` | Single-inode atomic lease check/update + post-commit lock notification hint. | Shared vs exclusive compatibility; `renew` requires `owner` + `expected_generation`. | `generation` increments monotonically on ownership/mode transitions. | Server-side commit; notification only after commit. | Bounded by `ctx`. | `release` returns `NotHeld` if absent. | Extraction owned by lock ports; reconnect triggers lock cache safety refresh. |
| `SharedChangeNotificationPort::subscribe` / `next_notification` | Best-effort push stream. | None (hints only; never authoritative). | At-least-once, coalescable; no ordering guarantee. | Non-durable hint. | Bounded by `ctx`. | Coalescable. | On disconnect/reconnect, MUST emit `ChangeNotificationKind::Reconnected` so caller runs a safety poll refresh. |
| `SharedAllocatorPort::reserve_client_slot` | Atomic counter increment. | Volume-scoped. | Strictly monotonic, never reused. | Server-side commit before local `redb` persistence. | Bounded by `ctx`. | Non-idempotent (minting a fresh slot is safe if unpersisted). | Unavailability keeps fresh client read-only (`degraded`). |
| `SharedAllocatorPort::reserve_allocator_namespaces` | Atomic pair reservation (`+2`). | Distinct 24-bit namespaces (`1..=0x00ff_ffff`). | Strictly monotonic, never reused. | Server-side commit before local `redb` persistence. | Bounded by `ctx`. | Non-idempotent (unused namespace gap is safe). | Unavailability leaves client `allocator-pending`. |
| `SharedAllocatorPort::advance_payload_upload_watermark` | Atomic upsert with `GREATEST`. | Server-side non-regression & non-delete guards. | `acked_through` strictly non-decreasing per namespace; never deleted. | Server-side commit. | Bounded by `ctx`. | Idempotent (`max(old, new)`). | Retryable on `Unavailable`. |
| `SharedVolumeSettingsPort::read_volume_settings` | Consistent read. | Fails closed with `UpgradeRequired` on unknown fields. | `revision` monotonic. | Remote read. | Bounded by `ctx`. | Pure read. | Retryable on `Unavailable`. |
| `SharedVolumeSettingsPort::compare_and_set_volume_settings` | Atomic revision CAS + `volume_settings` update + head bump + `MetaEvent::SetVolumeSettings` append + post-commit notify. | `PublicationFence` + `expected_revision` CAS + `ensure_publishable` check. | `revision = expected_revision + 1`; assigns monotonic `batch_version`. | Server-side commit; notify after commit. | Bounded by `ctx`. | Stale retry returns `RevisionConflict { current }`. | Caller re-reads and retries on `RevisionConflict`. |
| `SharedVolumeSettingsPort::update_shared_s3_settings` | Atomic `format_info` update (and optional `VolumeSettings` CAS + event + notify when `trash_days` is `Some`). | `PublicationFence` + `expected_uuid` verification. | S3-only emits **no** event/notify; `trash_days` advances `revision` and `head_version`. | Server-side commit. | Bounded by `ctx`. | Idempotent for S3-only fields. | Mounted clients pick up S3 changes via poll refresh (see §4). |

### Checkpoint, Bootstrap, and Pruning State Machine

The decisions around checkpoints live in
`crates/studiofs-meta/src/shared_metadata/checkpoints/` and reach storage only
through `SharedCheckpointPort` and `SharedVolumeBootstrapPort`. The module
contains no SQL; PostgreSQL rows, advisory locks, and triggers stay in
`pg_engine/`.

| Module | Decision |
| --- | --- |
| `freshness.rs` | When a checkpoint refresh is needed (version lag, payload bytes, age, missing format info). |
| `generation.rs` | Single-flight generation under the checkpoint lease, a stable source cut, retry backoff, and fenced publication with one session refresh. |
| `selection.rs` | Bootstrap checkpoint selection across the baseline slot (format 4, schema 1) and the serving encodings, excluding a rejected candidate and retrying within a fixed budget before falling back to the baseline. |
| `pruning.rs` | Safe prune floor, durable floor advance, and the maintenance-fenced prune driver. |
| `volume_policy.rs` | Maintenance and bootstrap/replay admission, cutover readiness (`CutoverRefused`), maintenance-change detection (`MaintenanceInProgress` gating), and the policy epoch compare-and-set. |

A backend adapter must provide these guarantees:

1. **Atomic checkpoint publish.** One server-side commit checks the
   `PublicationFence` and the checkpoint `LeaseToken`, requires a strictly
   newer `checkpoint_version` (or a missing format info at the same version),
   and stores the payload, checksum, and freshness counters. A refused publish
   changes nothing and is never reported as success.
2. **Fenced generation.** Only the live checkpoint-lease holder publishes. A
   takeover or expiry advances the lease fencing token, so the old holder's
   publish fails with `LeaseLost`. A stale publication session or policy epoch
   is refreshed once; a second refusal fails closed.
3. **Replay-vs-prune exclusion.** A prune deletes only complete batch groups
   at or below the safe floor: the minimum of the published baseline
   checkpoint and the oldest retained Snapshot v2 source. The deletion and the
   floor advance commit together, and a replay page read never observes a
   partial deletion. A reader whose cursor falls below the retained floor gets
   typed `RebootstrapRequired` (or `ReplayGap` when the gap is detected inside
   a page), never a short or empty page. Concurrent pruners exclude each
   other; the loser returns `Ok(None)`.
4. **Maintenance-fenced pruning.** Pruning is maintenance, not publication,
   so it needs no publication session. It carries a `MaintenanceFence`
   (policy epoch and maintenance capabilities) checked atomically with the
   deletion. A stale epoch is refreshed once from the volume policy; a missing
   capability or second stale epoch returns `MaintenanceFenced` with nothing
   deleted.
5. **Compare-version policy update.** A policy update compares the stored
   epoch and commits the new policy at the next epoch. A stale expected epoch
   succeeds only when the stored policy already equals the proposal (an
   ambiguous retry). A change to maintenance requirements is refused with
   `MaintenanceInProgress` until admitted maintenance has drained.

PostgreSQL implements guarantees 1 and 2 with the fenced upsert and the
`bootstrap_checkpoint_leases` row, 3 with the shared replay and exclusive
prune advisory locks, 4 with `fence_maintenance_epoch` and the maintenance
triggers, and 5 with the volume and `metadata_state` row locks.

### Maintenance Ports (Not Duplicated)

Destructive Snapshot v2 and Janitor GC operations remain on their existing
ports and are part of the same shared metadata protocol:

- `crates/studiofs-meta/src/snapshot_ports.rs`: `SnapshotJobStore`,
  `SnapshotCleanupStore`, `SnapshotMountStore`, `SnapshotPolicyStore`,
  `SnapshotSourceReader`, `UploadedFragmentLedger`.
- `crates/studiofs-meta/src/janitor.rs`: `JanitorMetadataSession` (global
  janitor lock, schema guard probe, eligibility checks, deletion claims &
  settlement, sweep checkpoints).

Both surfaces use the same server-side maintenance contract. The backend
must check the current policy epoch and required maintenance capabilities
atomically with each guarded operation. The existing port signatures carry
lease and claim identities; the adapter establishes the maintenance fence
from its validated maintenance authority.

| Existing operation | Atomic maintenance invariant | Current PostgreSQL mapping |
| --- | --- | --- |
| `JanitorMetadataSession::claim_deletions` and `UploadedFragmentLedger::claim_uploaded_object_deletion` | Verify maintenance epoch and capabilities in the same commit as reachability checks and deletion claims. | `janitor.rs` and `snapshot_reachability.rs` use `fence_maintenance`; claim triggers enforce the fence in `schema.rs`. |
| `SnapshotCleanupStore::{claim_next, renew_lease, finalize_deleted}` | Verify maintenance epoch and capabilities atomically with lease admission, renewal, or destructive finalization. Renewal and finalization also verify the current cleanup lease. | `snapshot_cleanup.rs` uses `fence_maintenance`; cleanup lease and Deleting-to-Deleted triggers enforce it in `schema.rs`. |

### Shared Lifecycle Policies, Remote Snapshot Factory, and Janitor Backend

The helpers and contracts in `crates/studiofs-meta/src/shared_metadata/lifecycle/` have no SQL or PostgreSQL driver dependencies.

| Module | Extracted Policy / Contract |
| --- | --- |
| `lifecycle/snapshot_policy.rs` | Snapshot v2 catalog and job parsing, lease duration validation, automatic policy generation CAS and wake scheduling, and the `RemoteSnapshotBackend` factory for commands that must avoid reopening local `redb`. |
| `lifecycle/janitor_policy.rs` | Sweep key validation, `JanitorRemoteProtection`, and `evaluate_janitor_eligibility`. The `JanitorRemoteBackend` trait lets `JanitorMetadataSession` use a backend supplied by the caller. |
| `lifecycle/trash_authority.rs` | Single-winner retained-entry CAS, expiry settings-revision checks, receipt removal candidate collection, and checkpoint and event extraction for authority seeding. |
| `lifecycle/volume_settings.rs` | Settings CAS, S3 patch validation, and the `SharedVolumeAdminBackend` session contract. Each CLI command uses one session for lookup and mutation. |
| `lifecycle/acl.rs` | Ordered `AclProjectionOp` extraction (`collect_acl_projection_ops`), consumed by PostgreSQL's `pg_engine/acl_projection.rs` mirror helper inside `publish_event_batch`. |
| `lifecycle/crypto.rs` | Redacted `VolumeCryptoKeyRecord`, `ACTIVE_CRYPTO_KEY_STATE`, and `validate_volume_crypto_provisioning` for `studiofs init`. |

The PostgreSQL adapter enforces payload watermark monotonicity, deletion-fence
and GC-queue pruning, snapshot reachability pins and mount admission, retention
expiry, and cleanup lease blockers atomically in SQL. Future backends must
provide equivalent atomic guarantees under the port contracts.

---

## 3. Mapping to Current PostgreSQL Implementation

The ports map to existing PostgreSQL code in
`crates/studiofs-meta/src/pg_engine/`. The mapping preserves the local-first
foreground read/write path, the existing synchronous hard-lock operations,
and the 14-statement event publication budget.

| Port Method | Current PostgreSQL Implementation (`crates/studiofs-meta/src/pg_engine/`) |
| --- | --- |
| `SharedVolumeBootstrapPort::resolve_volume` | `pg_engine.rs` (`read_shared_volume_format_info`), `sql.rs` (`SELECT_BOOTSTRAP_CHECKPOINT_DESCRIPTOR`) |
| `SharedVolumeBootstrapPort::read_volume_protocol` | `volume_protocol.rs` (`read_volume_protocol`, `read_volume_policy_and_head`), `sql.rs` (`SELECT_METADATA_REPLAY_STATE`) |
| `SharedVolumeBootstrapPort::inspect_cutover_dry_run` | `volume_protocol.rs` (`inspect_cutover_dry_run` reads shared readiness and sessions and calls the domain evaluator). |
| `SharedVolumeBootstrapPort::execute_feature_cutover` | `volume_protocol.rs` (`execute_feature_cutover` with `Some(expected_epoch)`, serialized under volume and metadata-state row locks; `apply_locked_volume_protocol_update` verifies maintenance has drained when required and commits policy, fence updates, and audit history). |
| `SharedVolumeBootstrapPort::read_compatible_checkpoint` | `metadata_io.rs` (`read_compatible_checkpoint`), `sql.rs` (`SELECT_COMPATIBLE_CHECKPOINT_DESCRIPTOR`, `CHECKPOINT_ENCODINGS_AVAILABLE`) |
| `SharedEventLogPort::publish_event_batch` | `metadata_io.rs` (`PgMetaEngine::push_event_log_batch_locked`, `push_projected_event_log_batch_locked`), `sql.rs` (`STAMP_AND_BUMP_METADATA_VERSION`, `STAMP_AND_LOCK_RETAINED_PUBLICATION`, `BUMP_METADATA_VERSION`, `INSERT_EVENT_LOG_BATCH`), `retained.rs` (`apply_retained_authority`), `snapshot_reachability.rs` (`apply_object_lifetime_changes`), `pg_notify` (`metadata_io.rs:1109`) |
| `SharedEventLogPort::read_head_state` | `metadata_sync.rs` (`PgMetaEngine::sync_metadata_with_source`), `sql.rs` (`SELECT_METADATA_HEAD_AND_COMPATIBLE_CHECKPOINT_VERSION`, `SELECT_CHECKPOINT_FRESHNESS`, `SELECT_METADATA_REPLAY_STATE`) |
| `SharedEventLogPort::read_event_page` | `metadata_io.rs` (`query_foreign_event_page`), called from `metadata_sync.rs`, `sql.rs` (`ACQUIRE_METADATA_REPLAY_ADVISORY_LOCK`, `SELECT_METADATA_REPLAY_STATE`, `SELECT_FOREIGN_EVENT_ROWS`) |
| `SharedCheckpointPort::claim_checkpoint_lease` | `shared_adapter/checkpoint_port.rs`, `sql.rs` (`CLAIM_BOOTSTRAP_CHECKPOINT_LEASE`); driven by `checkpoint_coordinator.rs` (`try_claim_checkpoint_lease`) |
| `SharedCheckpointPort::release_checkpoint_lease` | `shared_adapter/checkpoint_port.rs`, `sql.rs` (`RELEASE_BOOTSTRAP_CHECKPOINT_LEASE`); driven by `checkpoint_coordinator.rs` (`release_checkpoint_lease`) |
| `SharedCheckpointPort::publish_checkpoint` | `shared_adapter/checkpoint_port.rs` (`stamp_publication_session` in the transaction containing `UPSERT_FENCED_METADATA_CHECKPOINT`; the `test-successor` encoding path calls `fence_maintenance` before `DELETE_SUPERSEDED_CHECKPOINT_ENCODINGS`, deferring pruning on maintenance policy refusal); driven by `shared_metadata/checkpoints/generation.rs` (`publish_checkpoint_fenced`). |
| `SharedCheckpointPort::prune_event_log` | `shared_adapter/checkpoint_port.rs` (`prune_once`), driven by `shared_metadata/checkpoints/pruning.rs` (`prune_event_log_fenced`) from `event_log_pruning.rs` (`PgMetaEngine::run_event_log_prune_once`), `sql.rs` (`TRY_EVENT_LOG_PRUNE_ADVISORY_LOCK`, `SELECT_EVENT_LOG_PRUNE_STATE`, `SELECT_EVENT_LOG_SOURCE_PRUNE_FLOOR`, `DELETE_EVENT_LOG_PRUNE_BATCH`, `SELECT_EVENT_LOG_REMAINING_BELOW_FLOOR`, `UPDATE_EVENT_LOG_PRUNE_STATE`), `volume_protocol.rs` (`fence_maintenance_epoch`) |
| `SharedSessionPort::register_session` | `client_sessions.rs` (`REGISTER`, `SessionOwner::heartbeat` first registration; `PublicationSession::begin` for short-lived CLI writers) |
| `SharedSessionPort::renew_session` | `client_sessions.rs` (`RENEW`, `SessionOwner::heartbeat` / `heartbeat_on_pool`, `PublicationSession::renew`) |
| `SharedSessionPort::close_session` | `client_sessions.rs` (`CLOSE_OWNER`, `DELETE_SHORT_LIVED`, `SessionOwner::close` / `close_on_pool`, `PublicationSession::finish`) |
| `SharedSessionPort::list_sessions` | `client_sessions.rs` (`read_client_sessions`) |
| `SharedSessionPort::prune_expired_sessions` | `client_sessions.rs` (`PRUNE_EXPIRED`, `prune_expired_client_sessions`) |
| `SharedFileLockPort::{read,acquire,renew,release}_file_lock` | `engine_core.rs` (`MetaEngineCore` impl: `current_file_lock_lease`, `acquire_file_lock_lease`, `renew_file_lock_lease`, `release_file_lock_lease`; `pg_notify` on `studiofs_lock_vol_<vol>`), `lock_leases.rs`, `sql.rs` (`SELECT_FILE_LOCK_LEASE`) |
| `SharedChangeNotificationPort::subscribe` | `metadata_notify.rs` (`LISTEN studiofs_meta_vol_<vol>`), `lock_workers.rs` (`LISTEN studiofs_lock_vol_<vol>`) |
| `SharedAllocatorPort::reserve_client_slot` | `inode_allocator.rs` (`reserve_global_client_slot`, `counters.next_client_slot`) |
| `SharedAllocatorPort::reserve_allocator_namespaces` | `inode_allocator.rs` (`mint_allocator_state`, `counters.next_allocator_namespace` via `PG_NEXT_ALLOCATOR_NAMESPACE_COUNTER` in `pg_engine.rs`) |
| `SharedAllocatorPort::advance_payload_upload_watermark` | `snapshot_reachability.rs` (`publish_pending_payload_watermark`, `report_quiescent_payload_upload_watermark` / `snapshot_payload_upload_watermarks` upsert) |
| `SharedVolumeSettingsPort::read_volume_settings` | `volume_settings.rs` (`MetaVolumeSettings::volume_settings` impl on `PgMetaEngine`) |
| `SharedVolumeSettingsPort::compare_and_set_volume_settings` | `volume_settings.rs` (`update_volume_settings_in_tx`, `set_shared_trash_days`, `set_shared_logical_quota_bytes`, `set_shared_compression`) |
| `SharedVolumeSettingsPort::update_shared_s3_settings` | `volume_settings.rs` (`update_shared_s3_settings`) |

---

## 4. `SharedS3CredentialsObserver` and Diagnostic Generalization

### 4.1 Driving `SharedS3CredentialsObserver` from Poll Refresh

An S3-only `update_shared_s3_settings` (`studiofs umeta`) updates shared
`FormatInfo` without appending a metadata event or emitting a change
notification. The backend-neutral poll worker preserves this exact contract:

1. After a successful metadata sync cycle, the background poll worker calls
   `SharedVolumeBootstrapPort::resolve_volume` (or reads the refreshed
   `FormatInfo` from the shared backend).
2. If `endpoint`, `bucket`, `region`, `access_key`, or `secret_key` changed
   relative to the local `redb` `FormatInfo`, it persists the updated
   `FormatInfo` into local `redb`.
3. Only **after** the local `redb` commit succeeds, and only when the
   `(access_key, secret_key)` pair changed, it invokes the registered
   `SharedS3CredentialsObserver(&access_key, &secret_key)` so the mounted
   session's foreground S3 credential holder rotates live credentials without
   remounting.

### 4.2 Generalizing `PgSync*` Diagnostics Without Breaking Contracts

Existing IPC payloads, `studiofs status`, and
`crates/studiofs/tests/architecture_vocabulary_test.rs` pin the type names and
serialized representations of `PgSyncLifecycle`, `PgSyncStatus`,
`PgSyncFailure`, `PgSyncDiagnostics`, `PgSyncPageDiagnostics`, and
`PgSyncWriteAuthorityReason`.

`crates/studiofs-meta/src/shared_metadata/diagnostics.rs` introduces
backend-neutral type aliases (`SharedSyncLifecycle`, `SharedSyncStatus`,
`SharedSyncFailure`, `SharedSyncDiagnostics`, `SharedSyncPageDiagnostics`,
`SharedSyncWriteAuthorityReason`) pointing at those types. New replication
coordinator code (session ports+) and future adapters use the `SharedSync*` aliases
while keeping wire serialization, IPC status output, and vocabulary tests 100%
backward compatible.

---

## 5. Answers to Open Questions (`pg-metadata-inventory.md` §5.3)

1. **Capability & schema-component parameterization:**
   Keep the ADR 0018 capability sets (`read`, `write`, `maintain`) and wire
   formats of `volume_protocol` and `client_sessions` unchanged. Parameterize
   only the backend-specific `schema_components` list via
   `compat::shared_schema_components(backend)` (used by
   `ClientCapabilities::for_backend(backend)` and
   `VolumeRequirements::baseline_for(backend)`). PostgreSQL continues to
   require `POSTGRES_PAYLOAD_GC_SCHEMA` (`payload_gc = 2`); a non-SQL backend
   supplies its own schema component identities (or empty list until it defines
   versioned backend components). `ClientCapabilities::current()` and
   `VolumeRequirements::baseline()` remain PostgreSQL-compatible defaults for
   0.2.5 callers.

2. **Fencing semantics on non-SQL backends:**
   Server-side fencing is **mandatory** and cannot be weakened to client-side
   trust. On a non-SQL backend (e.g., Redis/Kvrocks), each fenced operation
   maps to an atomic server-side script/CAS:
   - `publish_event_batch`: one atomic script verifies format version,
     `write_requirement`, `policy_epoch`, live session lease + `fencing_token`,
     and `delete_pending` payload fence, checks any `retained_publication_digest`,
     increments head version, appends the batch, and updates side-effect state.
     Failures return typed `SharedMetadataError::PublicationFenced(...)`.
   - `publish_checkpoint`: one atomic step verifies publication authority and
     the checkpoint lease. Superseded encoding deletion also requires an
     atomic maintenance fence check.
   - `prune_event_log` and the existing destructive maintenance seams:
     an atomic operation verifies the maintenance epoch and capabilities with
     the mutation and its retention or lease guards. A refused fence leaves
     the destructive mutation unapplied.
   - `advance_payload_upload_watermark`: atomic `max(existing, new)` script
     with no delete operation exposed on the port.
   - If a backend cannot provide `ServerSidePublicationFencing` or
     `ServerSideMaintenanceFencing`, `SharedBackendProfile::require` fails
     closed with `SharedMetadataError::UnsupportedCapability`.

3. **Dump/load portability:**
   Yes. Dump/load remains a backend-neutral logical format (`FormatInfo`,
   `VolumeProtocol`, `ServingCheckpoint`, ordered `MetaEvent` batches, and
   allocator/slot counters) implemented via a future `SharedMetadataAdminPort`
   so a volume dumped from PostgreSQL can be inspected or restored without
   exposing SQL table layouts to `crates/studiofs/src/cli/dump_load.rs`.
   The CLI adapter implemented this port as `SharedMetadataAdminBackend`
   (`shared_metadata/admin.rs`): `export_volume` and `restore_volume` carry
   typed records, and `crates/studiofs/src/cli/dump_load.rs` no longer contains
   SQL. Dump version 6 names the source backend and records that
   backend's schema revisions, so a dump moves between PostgreSQL and Redis.

4. **Encryption key table (`volume_crypto_keys`):**
   `SharedMetadataAdminPort::init_volume` (implemented in adapter separation as
   `SharedMetadataAdminBackend::create_volume`) carries active volume key-material
   persistence explicitly as part of volume provisioning, while runtime
   continues to read active encryption metadata from `FormatInfo`. Non-SQL
   backends must store key material under the same transport-encryption
   contract (`docs/transport-encryption-contract.md`, TLS-protected backend
   link, never logged or exposed in `Debug`).

5. **ACL mirroring (`acl_rules`):**
   `acl_rules` is a PostgreSQL-only projection maintained inside the PostgreSQL
   adapter's `publish_event_batch` implementation for backward compatibility
   with existing PostgreSQL schema/startup checks (`startup_schema.rs`).
   Foreground reads serve ACLs from local `redb` (populated via `MetaEvent::SetAclRule`
   / `RemoveAclRule` and serving checkpoints), so non-SQL backends do **not**
   need a separate mirrored `acl_rules` store.

6. **14-statement publication budget across trait boundaries:**
   Confirmed. `SharedEventLogPort::publish_event_batch` is a single
   coarse-grained call carrying `Vec<EncodedEventBatch>`, `PublicationFence`,
   optional `retained_publication_digest`, and optional `PayloadUploadWatermark`.
   The PostgreSQL adapter executes the entire publication inside one pooled
   transaction using `STAMP_AND_BUMP_METADATA_VERSION`, preserving the exact
   14-statement budget verified by
   `tools/test_successor/check_publication_statements.py`.

7. **Layout gate updates:**
   The port extraction moves no `pg_engine/` files, so `pg_engine_test_layout.rs` stays
   untouched in this issue. When session ports and lock ports extract backend-neutral
   modules (`checkpoint_freshness.rs`, `local_state.rs`, `remote_apply.rs`,
   replication flush/sync, lock workers) out of `pg_engine/`, they will update
   `crates/studiofs-meta/tests/pg_engine_test_layout.rs` in lockstep.

---

## 6. Primitive Requirements for Non-SQL Backends

Without committing to specific Redis/Kvrocks key layouts or data structures,
any non-SQL adapter implementing these ports must provide the following
primitives (declared via `SharedBackendProfile`):

1. **Atomic multi-record scripted CAS (`AtomicMultiRecordPublication` + `ServerSidePublicationFencing`):**
   Ability to atomically validate `PublicationFence`, check an idempotency
   receipt, increment the per-volume head version, append ordered event rows,
   and update retained-trash authority + payload reachability/watermark state
   in one indivisible server-side execution.
2. **Server-side maintenance fencing (`ServerSideMaintenanceFencing`):**
   Ability to atomically validate `MaintenanceFence` and retention guards
   (snapshot source floor, active mount/cleanup leases) before deleting events,
   checkpoints, or claiming payload deletions.
3. **Dense monotonic per-volume versioning (`MonotonicPerVolumeVersion`):**
   Strictly sequential `batch_version` allocation (`+1` per batch) with
   deterministic within-batch ordering `(batch_version, seq_id)` and bounded
   range reads by `(after_version, target_version]` that never split a batch.
4. **Server-clock TTL leases with monotonic fencing tokens (`LeaseTtlWithFencingTokens`):**
   Client sessions, checkpoint leases, and snapshot leases must expire on the
   **backend's** clock (never trusting client clocks) and increment a monotonic
   `fencing_token` on expiry, takeover, or close.
5. **Cross-client file-lock leases (`CrossClientFileLocks`):**
   Per-inode shared/exclusive lease state with server-clock expiry and
   monotonic `generation` counter.
6. **Monotonic counters and non-regressing watermarks (`MonotonicCountersAndWatermarks`):**
   Never-reused client-slot and paired allocator-namespace counters, plus
   monotonic `max(old, new)` payload upload watermarks that cannot regress or
   be deleted.
7. **Best-effort change notifications with reconnect detection (`ChangeNotification`):**
   Optional push hint stream (pub/sub or keyspace watch) that emits
   `ChangeNotificationKind::Reconnected` on every stream reconnect so callers
   perform a mandatory safety poll refresh. If a backend omits this primitive,
   `SharedBackendProfile::require(ChangeNotification, ...)` fails closed and
   callers fall back explicitly to bounded polling.

The qualification harness measured these primitives against pinned Kvrocks, Redis OSS and
Valkey servers. The verdict, the matrix and the resulting design rules are in
`docs/architecture/redis-compatible-backend-feasibility.md`.
