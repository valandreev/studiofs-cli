# Extract Distributed Lock Lease and Notification Lifecycle from PostgreSQL Transport (SFS-1037)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds.

This document is maintained in accordance with `.agent/PLANS.md` from the repository root. It builds on the checked-in predecessor plans `.agent/execplans/sfs-1035-replication-coordinator.md` (which moved the replication coordinator, client sessions, and S3 credential observer refresh into `crates/studiofs-meta/src/shared_metadata/replication/`) and `.agent/execplans/sfs-1036-checkpoints-bootstrap-pruning.md` (which moved checkpoint generation, bootstrap selection, and event-log pruning into `crates/studiofs-meta/src/shared_metadata/checkpoints/`).

## Purpose / Big Picture

StudioFS serves mounted filesystem operations locally from `redb`, while a shared metadata backend coordinates cross-client hard file locks (`flock`), push change notifications (metadata invalidation and file-lock wakeups), and exclusive maintenance leases. Today that shared backend is PostgreSQL (`crates/studiofs-meta/src/pg_engine/`). Before this change, file-lock lease transitions (shared versus exclusive compatibility, upgrade/downgrade, ownership checks, expiry, monotonic generation, and fencing), notification subscription reconnect and fallback-poll reconciliation loops, and background worker lifecycle management were written inline with `tokio_postgres` row locks and `LISTEN`/`NOTIFY` loops.

After this change, the shared lease policies, file-lock state machine, notification-as-hint subscription and reconnect/poll coordinator, and background worker lifecycle live in a backend-neutral module `crates/studiofs-meta/src/shared_metadata/coordination.rs` and its submodules with zero `tokio_postgres` or SQL dependencies. A new `SharedJanitorLockPort` trait in `crates/studiofs-meta/src/shared_metadata/ports.rs` defines the renewable fenced lease contract for the global per-volume Janitor lock that non-SQL backends require, while PostgreSQL keeps its session advisory lock (`pg_janitor_lock_key`). The PostgreSQL adapter implements `SharedFileLockPort` and `SharedChangeNotificationPort`, keeping `file_lock_leases` row locks (`FOR UPDATE`) and `LISTEN`/`NOTIFY` inside `pg_engine` while delegating all lease decisions and notification/renewal loops to `shared_metadata::coordination`.

A contributor can verify the result three ways. First, backend-neutral unit tests in `crates/studiofs-meta/src/shared_metadata/tests.rs` exercise file-lock contention, shared/exclusive upgrades and downgrades, expiry takeover with strictly monotonic generation across two client instances, stale-owner fencing rejection, dropped notification hints reconciled by fallback polling, reconnect safety refreshes, `VolumeSettings` and `SharedS3CredentialsObserver` convergence, global janitor lock fencing, and worker lifecycle shutdown against the in-memory adapter with no PostgreSQL running. Second, the existing PostgreSQL lock-lease, lock-worker, and metadata-notify tests continue to pass through the adapter. Third, searching `crates/studiofs-meta/src/shared_metadata/coordination/` finds no `tokio_postgres` imports or SQL strings.

## Progress

- [x] (2026-12-05 13:30Z) Verified clean branch `feature/sfs-1037-extract-distributed-lock-lease-and` from `main` (`67ffbb50`). Read root `AGENTS.md`, `crates/studiofs-meta/AGENTS.md`, `.agent/PLANS.md`, ADR 0019, and predecessor ExecPlan SFS-1036.
- [x] (2026-12-05 13:34Z) Audited `pg_engine/{lock_leases.rs, lock_workers.rs, metadata_notify.rs, engine_core.rs, lifecycle.rs, janitor.rs, snapshot_mount_leases.rs, volume_settings.rs, shared_adapter.rs, runtime.rs}` and `shared_metadata/{ports.rs, types.rs, tests.rs}`. Confirmed baseline `cargo test -p studiofs-meta --lib shared_metadata` passes (68 passed).
- [x] (2026-12-05 13:40Z) Milestone 1: Created `shared_metadata/coordination/` (`leases.rs`, `file_locks.rs`, `notifications.rs`, `workers.rs`) and added `SharedJanitorLockPort` to `shared_metadata/ports.rs`.
- [x] (2026-12-05 13:43Z) Milestone 2: Implemented `SharedFileLockPort` and `SharedChangeNotificationPort` on `PgSharedMetadataAdapter`, and delegated `pg_engine` lock operations, notification listeners, lock-renew worker, and `PgBackgroundWorkers` to `shared_metadata::coordination`.
- [x] (2026-12-05 13:53Z) Milestone 3: Upgraded `InMemorySharedMetadataAdapter` and added 12 backend-neutral unit tests (80 total passing in `shared_metadata`); verified focused unit tests (`lock`: 50 passed, `metadata_notify`: 2 passed) and all 16 live PostgreSQL ignored tests (`lock_leases`: 8, `lock_workers`: 2, `metadata_notify`: 6).
- [x] (2026-12-05 13:55Z) Milestone 4: Extended ADR 0019 with Section 9 (distributed lease inventory, fencing, and notification contract), updated this ExecPlan, and ran all formatting, check, clippy, and diff gates.
- [x] (2026-12-05) Review rounds 2-3 (GPT-6.2 Sol Spec/Standards, Kilo Code): clock read after `FOR UPDATE`, sweep not starved by hints, idempotent exclusive renew retries, late renew replies ignored, `LISTEN` deadline, lock calls use `port_deadline_budget`, janitor tokens retired on release and expired releases rejected, in-memory hints scoped. `shared_metadata`: 84 passed. Deferred: file-lock generation reset after final release (pre-existing on main; preserving it changes the persisted row lifecycle, see SFS-1039).

## Surprises & Discoveries

- Observation: In `crates/studiofs-meta/src/pg_engine/engine_core.rs` (`acquire_file_lock_lease`), when an existing `file_lock_leases` row had expired (`lease_expires_at_unix_ms <= now_ms`), `current_file_lock_lease_from_row` returned `Ok(None)` and the acquire branch reset `generation` to `1` instead of advancing from the expired row's prior generation.
  Evidence: Lines 344-359 of `crates/studiofs-meta/src/pg_engine/engine_core.rs` discard the expired row before setting `generation: 1`. Retaining `prior_generation` from the row and computing `prior_generation.saturating_add(1)` keeps generations strictly monotonic across expiry and takeover while still starting at `1` for newly inserted rows (which initialize `generation = 0`).
- Observation: `PgConnectionPool` in `crates/studiofs-meta/src/pg_engine/runtime.rs` already owns `postgres_url: String` and `connect_timeout: Duration`. Exposing crate-internal getters lets `PgSharedMetadataAdapter` implement `SharedChangeNotificationPort::subscribe` without changing `PgSharedMetadataAdapter::new`'s signature.
- Observation: On Windows in this sandbox, `cargo test` fails to locate `link.exe` because rustc's MSVC discovery cannot query VS Build Tools inside the sandbox; running `cargo` test/clippy commands with `BypassSandbox: true` succeeds cleanly (`68 passed` in 0.03s).

- Review round 1 (2026-12-05): the PG file-lock listener read leases through
  the shared command pool on its private runtime, so pooled connections could be
  driven by the wrong runtime; it now owns a single-connection pool. A stale
  `Lost` renew now forgets the held lease only at the generation it renewed.
  Removed unused `refresh_all_cached`/`renew_due_leases`, dead PG assert code and
  `pg` wording in shared worker errors. Skipped: synthetic VolumeSettings test
  hook (PG convergence stays covered by pg_engine tests) and the pre-existing
  missing `ctx.deadline` in PG `subscribe`.

## Decision Log

- Decision: Organize the new backend-neutral modules under `crates/studiofs-meta/src/shared_metadata/coordination.rs` with submodules `leases.rs`, `file_locks.rs`, `notifications.rs`, and `workers.rs`.
  Rationale: Mirrors `shared_metadata/replication/` (SFS-1035) and `shared_metadata/checkpoints/` (SFS-1036), keeping `shared_metadata/` consistent and modular without bloating `ports.rs` or `types.rs`.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Keep file-lock `generation` strictly monotonic across expiry and takeover by passing `prior_generation` (from the existing row, or `0` if none) into `evaluate_file_lock_acquire`.
  Rationale: Prevents an expired holder's stale generation token from ever colliding with a new holder's generation after takeover. First-ever acquire still produces generation `1` because `INSERT ... ON CONFLICT DO NOTHING` seeds `generation = 0`.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Enforce strict `current.generation == expected_generation` fencing on exclusive file-lock renewal (`HardLockKind::Exclusive`), while allowing multi-holder shared lock renewal when `owner` is still present in `shared_owners` and `current.generation >= expected_generation` (`expected_generation > 0`).
  Rationale: When a second reader joins a shared lock, `generation` increments even though the first reader still legitimately holds the shared lock. Conversely, for an exclusive lock, any generation mismatch proves the holder lost authority or missed a state transition and must receive `FileLockLeaseRenewOutcome::Lost`.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Add `SharedJanitorLockPort` (with `try_acquire_janitor_lock`, `renew_janitor_lock`, `release_janitor_lock`, no default bodies) to `shared_metadata/ports.rs` and pure single-flight fenced lease evaluation to `coordination/leases.rs`, while retaining PostgreSQL's session advisory lock (`pg_janitor_lock_key`) in `pg_engine/janitor.rs`.
  Rationale: Satisfies item 7 of the lease inventory so non-SQL backends have a typed renewable fenced lease port and policy without regressing PostgreSQL's zero-heartbeat session-bound advisory lock behavior.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Inventory all seven lease families in `coordination/leases.rs`, ADR 0019, and this ExecPlan; extract `file_lock_leases`, notification/worker lifecycle, and `SharedJanitorLockPort` policy now, reuse SFS-1035 (`client_sessions`) and SFS-1036 (`bootstrap_checkpoint_leases`), and explicitly defer physical extraction of `snapshot_creation_leases` / `snapshot_cleanup_leases` / `snapshot_policy_evaluator_leases`, `snapshot_mount_leases`, and per-object payload deletion claims (`reconcile_owner` / `reconcile_fence`) to SFS-1038/SFS-1039.
  Rationale: Keeps SFS-1037 focused and minimal while ensuring every lease family has a documented backend-neutral policy contract and clear ownership.
  Date/Author: 2026-12-05 / Antigravity

## Outcomes & Retrospective

All four milestones are complete. Distributed file-lock lease policy (shared/exclusive compatibility, upgrades/downgrades, ownership, expiry, monotonic generation across takeover, and stale-owner fencing), notification-as-hint subscription and reconnect/fallback-poll reconciliation loops, owned background worker lifecycle (`BackgroundWorkerRegistry`), and the full 7-family lease inventory plus `SharedJanitorLockPort` now live in `crates/studiofs-meta/src/shared_metadata/coordination/` and `ports.rs` with zero `tokio_postgres` or SQL dependencies (enforced by `coordination_modules_contain_no_postgres_or_sql`).

PostgreSQL retains `file_lock_leases` `FOR UPDATE` row locks, `SELECT pg_notify(...)`, `LISTEN` connections, and the `pg_janitor_lock_key` session advisory lock inside `pg_engine`, delegating all policy decisions and notification/worker loops to `shared_metadata::coordination`. Persisted formats and SQL schema are unchanged.

Validation summary:
- `cargo test -p studiofs-meta --lib shared_metadata`: 84 passed, 0 failed after review rounds (Milestone 3 snapshot: 80 passed with 12 new tests).
- `cargo test -p studiofs-meta --lib lock`: 50 passed, 0 failed (24 PG-ignored).
- `cargo test -p studiofs-meta --lib metadata_notify`: 2 passed, 0 failed (6 PG-ignored).
- Live PostgreSQL ignored suites against `.env`: `lock_leases` (8 passed), `lock_workers` (2 passed), `metadata_notify` (6 passed) — 16 passed, 0 failed.

Deferred to SFS-1038/SFS-1039 (cataloged in `coordination::leases::LeaseKind` and ADR 0019 Section 9): physical extraction of `snapshot_creation_leases` / `snapshot_cleanup_leases` / `snapshot_policy_evaluator_leases`, `snapshot_mount_leases`, and per-object payload deletion claims (`reconcile_owner` / `reconcile_fence`).

## Context and Orientation

StudioFS metadata lives in `crates/studiofs-meta/`. Local serving uses `RedbMetaEngine`. Shared coordination uses the SFS-1034 port traits in `crates/studiofs-meta/src/shared_metadata/ports.rs`, with domain types in `crates/studiofs-meta/src/shared_metadata/types.rs` and `crates/studiofs-meta/src/schema.rs`.

Seven distributed lease families exist across the shared metadata subsystem:

1. `client_sessions`: mount and maintenance sessions (15s heartbeat, 60s TTL, 24h inactive retention, monotonic `fencing_token`). Already extracted in SFS-1035 (`crates/studiofs-meta/src/shared_metadata/replication/sessions.rs` and `SharedSessionPort`).
2. `file_lock_leases`: shared/exclusive per-inode locks (`shared_owners`, `exclusive_owner`, monotonic `generation`, server-side expiry). Primary extraction target of this task (`SharedFileLockPort` + `shared_metadata::coordination::file_locks`).
3. `bootstrap_checkpoint_leases`: single-flight per-volume checkpoint publication lease. Already extracted in SFS-1036 (`crates/studiofs-meta/src/shared_metadata/checkpoints/generation.rs` and `SharedCheckpointPort`).
4. `snapshot_creation_leases`, `snapshot_cleanup_leases`, `snapshot_policy_evaluator_leases`: single-flight renewable fenced leases for Snapshot v2 lifecycle workers. Already behind `crates/studiofs-meta/src/snapshot_ports.rs`; physical extraction of their PG SQL/policy into `shared_metadata` is deferred to SFS-1038/SFS-1039.
5. `snapshot_mount_leases`: multi-holder read-mount leases protecting deleting snapshots (`crates/studiofs-meta/src/pg_engine/snapshot_mount_leases.rs` implementing `SnapshotMountStore`). Physical extraction deferred to SFS-1038/SFS-1039.
6. Per-object payload deletion claim (`reconcile_owner` / `reconcile_fence` in `crates/studiofs-meta/src/pg_engine/janitor.rs` behind `JanitorMetadataSession`): per-object lease/fence preventing concurrent GC deletion races. Physical extraction deferred to SFS-1038/SFS-1039.
7. Global per-volume Janitor lock: today a PostgreSQL session advisory lock (`pg_janitor_lock_key` in `crates/studiofs-meta/src/pg_engine/janitor.rs`). Non-SQL backends require a renewable fenced lease; this task defines `SharedJanitorLockPort` and its pure lease policy in `shared_metadata::coordination::leases`, while PostgreSQL retains the session advisory lock.

Notifications in StudioFS are strictly best-effort hints:
- Metadata notifications (`ChangeNotificationScope::Metadata`) wake peer metadata catch-up (`sync_metadata_with_source`), which replays `MetaEvent` batches including `MetaEvent::SetVolumeSettings` (trash-days, quota, compression) and wakes VFS invalidation (`metadata_invalidation_notify`). Because `umeta` S3-only credential updates emit no metadata event, fallback polling and safety refreshes also call `refresh_shared_s3_format_info` -> `apply_shared_s3_format_info` (`SharedS3CredentialsObserver`) so S3 credentials converge even without notifications.
- File-lock notifications (`ChangeNotificationScope::FileLocks`) wake peer cache refreshes for a specific inode (`FileLockChanged { ino: Some(ino) }`) or all cached inodes (`FileLockChanged { ino: None }` / `Reconnected` / periodic safety refresh).

## Plan of Work

In Milestone 1, we add `SharedJanitorLockPort` to `crates/studiofs-meta/src/shared_metadata/ports.rs` (with no default method bodies, preserving the source-scan invariant) and create `crates/studiofs-meta/src/shared_metadata/coordination.rs` with four submodules:
- `leases.rs`: `LeaseKind`, `LeaseExclusivity`, `LeasePolicy`, `lease_policy_for(LeaseKind)`, and pure single-flight exclusive fenced lease transitions (`ExclusiveLeaseAcquireDecision`, `ExclusiveLeaseRenewDecision`, `ExclusiveLeaseReleaseDecision`) used by `SharedJanitorLockPort` and future non-SQL maintenance leases.
- `file_locks.rs`: pure file-lock lease policy (`is_file_lock_expired`, `compute_file_lock_expiry_ms`, `file_lock_renewal_interval`, `file_lock_retry_interval`, `evaluate_file_lock_acquire`, `evaluate_file_lock_renew`, `evaluate_file_lock_release`, `is_file_lock_owner_fenced`), in-memory `FileLockCache` and `HeldFileLockTracker` (tracking `lease_ttl`, `generation`, and `next_renew_at`), and async coordinator helpers over `SharedFileLockPort`.
- `notifications.rs`: `NotificationBackoffPolicy`, `MetadataNotificationLoopConfig`, `FileLockNotificationLoopConfig`, and async driver functions (`run_metadata_notification_loop`, `run_file_lock_notification_loop`) over `SharedChangeNotificationPort` + `SharedFileLockPort`. Both drivers treat notifications as hints, perform a mandatory safety refresh on initial connect and on every `ChangeNotificationKind::Reconnected`, back off exponentially on errors, and exit cleanly on `CancellationToken` or shutdown flag.
- `workers.rs`: backend-neutral `BackgroundWorkerKind` and `BackgroundWorkerRegistry` extracted from `PgBackgroundWorkers` (start/install idempotency, `signal_stop`, bounded `shutdown(timeout)`, `Drop` reaping).

In Milestone 2, we add `crates/studiofs-meta/src/pg_engine/shared_adapter/lock_and_notify_port.rs` implementing `SharedFileLockPort` and `SharedChangeNotificationPort` (+ `PgChangeSubscription`) on `PgSharedMetadataAdapter`. The PG implementation preserves the exact SQL (`file_lock_leases` `FOR UPDATE`, `SELECT pg_notify(...)`, `LISTEN studiofs_meta_vol_<id>`, `LISTEN studiofs_lock_vol_<id>`) while delegating all acquire/renew/release/expiry/generation transitions to `shared_metadata::coordination::file_locks`. We then update `pg_engine/{engine_core.rs, lock_leases.rs, lock_workers.rs, metadata_notify.rs, lifecycle.rs, pg_engine.rs}` to delegate through these ports and `shared_metadata::coordination`.

In Milestone 3, we upgrade `InMemorySharedMetadataAdapter` in `crates/studiofs-meta/src/shared_metadata/tests.rs` to use the real file-lock policy, janitor lock policy, and multi-event/reconnectable notification subscriptions, and add unit tests covering contention, shared/exclusive transitions, expiry takeover with monotonic generation across two clients, stale-owner rejection, notification loss reconciled by poll, reconnect safety refresh, `VolumeSettings` and `SharedS3CredentialsObserver` convergence, janitor lock fencing, and worker shutdown.

In Milestone 4, we add Section 9 to `docs/adr/0019-backend-neutral-shared-metadata-protocol.md`, finalize this ExecPlan, run all validation gates, and commit in logical steps.

## Concrete Steps

All commands run from `E:\dev\studiofs-cli`:

    cargo fmt --all -- --check
    cargo check -p studiofs-meta --all-targets
    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo test -p studiofs-meta --lib shared_metadata
    cargo test -p studiofs-meta --lib lock
    cargo test -p studiofs-meta --lib metadata_notify
    git diff --check

If `.env` PostgreSQL services are reachable, also run the ignored PG lock and metadata-notify suites with `.env` loaded without printing secrets.

## Validation and Acceptance

- `rg "tokio_postgres|SELECT |INSERT |UPDATE |DELETE |LISTEN |pg_notify" crates/studiofs-meta/src/shared_metadata/coordination` returns no matches.
- `cargo test -p studiofs-meta --lib shared_metadata` passes with nonzero new tests covering every required lock, fencing, notification, reconnect, fallback-poll, janitor-lock, and worker-lifecycle scenario.
- `cargo test -p studiofs-meta --lib lock` and `metadata_notify` pass with nonzero test counts.
- `cargo fmt --all -- --check`, `cargo check -p studiofs-meta --all-targets`, `cargo clippy -p studiofs-meta --all-targets -- -D warnings`, and `git diff --check` all exit 0.

## Idempotence and Recovery

All changes are additive or refactorings inside `crates/studiofs-meta/` and `docs/adr/0019-backend-neutral-shared-metadata-protocol.md`. No database schema or persisted wire format changes are introduced. Each milestone can be verified independently with `cargo check` and `cargo test`.

## Artifacts and Notes

(Validation outputs and commit SHAs will be recorded here as milestones complete.)

## Interfaces and Dependencies

In `crates/studiofs-meta/src/shared_metadata/ports.rs`:

    pub trait SharedJanitorLockPort: Send + Sync {
        fn try_acquire_janitor_lock<'a>(
            &'a self,
            volume_id: i64,
            owner: &'a str,
            ttl: Duration,
            ctx: &'a RemoteCallContext,
        ) -> SharedMetadataFuture<'a, Option<LeaseToken>>;

        fn renew_janitor_lock<'a>(
            &'a self,
            volume_id: i64,
            lease: &'a LeaseToken,
            ttl: Duration,
            ctx: &'a RemoteCallContext,
        ) -> SharedMetadataFuture<'a, Option<LeaseToken>>;

        fn release_janitor_lock<'a>(
            &'a self,
            volume_id: i64,
            lease: &'a LeaseToken,
            ctx: &'a RemoteCallContext,
        ) -> SharedMetadataFuture<'a, bool>;
    }

In `crates/studiofs-meta/src/shared_metadata/coordination/`:
- `leases.rs`: `LeaseKind`, `LeaseExclusivity`, `LeasePolicy`, `lease_policy_for`, `evaluate_exclusive_lease_acquire`, `evaluate_exclusive_lease_renew`, `evaluate_exclusive_lease_release`, `validate_lease_fence`.
- `file_locks.rs`: `FileLockAcquireDecision`, `FileLockRenewDecision`, `FileLockReleaseDecision`, `evaluate_file_lock_acquire`, `evaluate_file_lock_renew`, `evaluate_file_lock_release`, `is_file_lock_expired`, `is_file_lock_owner_fenced`, `FileLockCache`, `HeldFileLockTracker`, `HeldFileLockEntry`, `FileLockLeaseCoordinator`.
- `notifications.rs`: `NotificationBackoffPolicy`, `MetadataNotificationLoopConfig`, `FileLockNotificationLoopConfig`, `run_metadata_notification_loop`, `run_file_lock_notification_loop`.
- `workers.rs`: `BackgroundWorkerKind`, `BackgroundWorkerRegistry`.
