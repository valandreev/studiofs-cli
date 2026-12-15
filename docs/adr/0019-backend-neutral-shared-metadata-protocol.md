# Backend-Neutral Shared Metadata Protocol And Capability Contracts

Status: Accepted. Builds on the PostgreSQL metadata inventory in
[pg-metadata-inventory.md](../architecture/pg-metadata-inventory.md)
and the version/capability model in
[ADR 0018](0018-version-identities-and-capability-model.md). Detailed
per-operation invariants, PostgreSQL adapter mappings, and answers to the
inventory open questions live in
[shared-metadata-protocol.md](../architecture/shared-metadata-protocol.md).

## Context

StudioFS uses local `redb` as the foreground serving view for mounted
filesystem operations, while a shared metadata backend supplies bootstrap
checkpoints, ordered event replication, monotonic allocators, client session
leases, cross-client file locks, and maintenance coordination. Today that
shared backend is PostgreSQL (`crates/studiofs-meta/src/pg_engine/`), and
PostgreSQL assumptions leak across crate boundaries:

- `MetadataBackend::Postgres` is checked directly in `lib.rs`, `engine.rs`,
  `redb_engine*`, `janitor.rs`, and `crates/studiofs/src/cli/*`.
- `compat.rs` hardcodes `POSTGRES_PAYLOAD_GC_SCHEMA` in capability evaluation.
- Replication orchestration, checkpoint coordination, event-log pruning,
  session heartbeats, and `VolumeSettings` CAS are coupled to `tokio_postgres`
  transactions, advisory locks, and `LISTEN`/`NOTIFY`.

Adding a non-SQL shared metadata backend (such as Redis/Kvrocks in 0.2.7+)
without a large refactor requires a typed, backend-neutral protocol boundary
that preserves every existing consistency, fencing, and performance invariant
— including the local-first foreground guarantee and PostgreSQL's 14-statement
publication budget.

## Decision

### 1. Layering and ownership

The shared metadata subsystem follows the workspace dependency direction:

```text
domain <- ports <- application <- adapters
```

- **Domain** (`schema`, `events`, `snapshot`, `trash`, `allocator_state`,
  `version`, `compat`, `volume_protocol`, `client_sessions`, and the pure
  replication/projection logic): backend-neutral data models and rules.
- **Ports** (`crates/studiofs-meta/src/shared_metadata/`, plus the existing
  [`snapshot_ports.rs`](../../crates/studiofs-meta/src/snapshot_ports.rs) and
  [`janitor.rs`](../../crates/studiofs-meta/src/janitor.rs) maintenance seams):
  typed, backend-neutral traits, errors, and backend primitive descriptors.
- **Application** (future `ReplicatedMetaEngine` in session ports and lock/notify
  workers in lock ports): owns local `RedbMetaEngine`, local replay cursor,
  overlay conflict resolution, flush backlog, checkpoint freshness policy, and
  background worker lifecycle; talks to remote state only through ports.
- **Adapters** (`pg_engine` today; future Redis/Kvrocks adapter): implement
  the ports using backend-specific transport, storage, and server-side guards.

### 2. Coarse-grained atomic domain ports instead of a generic KV/transaction API

Ports are defined at **domain-operation granularity**, not as generic
`begin_tx` / `get` / `put` / `advisory_lock` primitives:

- `SharedEventLogPort::publish_event_batch` is **one coarse-grained atomic
  call**. In a single atomic server-side step it checks the `PublicationFence`
  (format version, write requirement, policy epoch, live session lease +
  fencing token), checks any `retained_publication_digest` idempotency receipt,
  advances the dense monotonic per-volume head version, appends the
  single-client event batch(es), co-commits side effects (retained trash
  authority CAS + receipt insert, ACL projection where applicable, payload
  reachability / `PAYLOAD_PUBLICATION_FENCED` check + GC candidate enqueue,
  optional monotonic payload upload watermark), and emits a post-commit change
  notification hint.
- Keeping publication as one call preserves PostgreSQL's 14-statement
  publication budget (`tools/test_successor/check_publication_statements.py`)
  and allows a non-SQL backend to execute the entire step as one atomic
  scripted CAS without exposing SQL transactions or advisory locks.
- The other ports follow the same domain granularity:
  `SharedVolumeBootstrapPort`, `SharedCheckpointPort`, `SharedSessionPort`,
  `SharedFileLockPort`, `SharedChangeNotificationPort`, `SharedAllocatorPort`,
  and `SharedVolumeSettingsPort`. The bootstrap port exposes read-only
  cutover readiness and an atomic policy epoch CAS for feature transitions,
  using the existing `volume_protocol` model. Checkpoint publish checks
  publication authority and the checkpoint lease atomically with the upsert.
  Pruning superseded encodings additionally requires a maintenance fence.
- Destructive Snapshot v2 and Janitor GC operations stay on their existing
  port surfaces (`crate::snapshot_ports::*` and
  `crate::janitor::JanitorMetadataSession`) rather than being duplicated; they
  are part of the same shared metadata protocol and must generalize off
  PG-only `MetadataBackend::Postgres` checks to `MetadataBackend::is_shared_remote()`.

### 3. Asynchronous boxed-future port signatures with explicit deadlines

All remote-facing port methods return
`SharedMetadataFuture<'a, T> = Pin<Box<dyn Future<Output = SharedMetadataResult<T>> + Send + 'a>>`
and accept `&'a RemoteCallContext` (monotonic `deadline: Instant` plus
cooperative `cancel: CancellationToken`):

- Mirrors the established `SnapshotPortFuture<'a, T>` convention in
  `crates/studiofs-meta/src/snapshot_ports.rs`.
- Keeps every port object-safe (`Arc<dyn ...>`) without adding `async_trait` or
  any new workspace dependency.
- Matches how `PgMetaEngine` already drives `tokio_postgres` on its dedicated
  `PgRemoteRuntime` and how CLI admin commands and future async Redis/Kvrocks
  clients execute remote I/O, avoiding nested `block_on` traps.
- Makes bounded execution and cooperative shutdown first-class at the trait
  boundary.

### 4. No default trait method bodies

No trait in `crates/studiofs-meta/src/shared_metadata/ports.rs` may provide a
default method body. Safety-sensitive guarantees (publication fencing,
maintenance fencing, lease verification, monotonic allocation, and replay-floor
coordination) must never degrade silently to a no-op when an adapter forgets to
override a method. This rule is enforced by a compile-time stub implementor and
a source-scan unit test in `shared_metadata/tests.rs`.

### 5. Fail-closed backend primitive profile, reusing ADR 0018 for protocol capabilities

`SharedBackendProfile` describes **only** the low-level storage and
coordination primitives an adapter provides (`AtomicMultiRecordPublication`,
`ServerSidePublicationFencing`, `ServerSideMaintenanceFencing`,
`MonotonicPerVolumeVersion`, `ChangeNotification`, `LeaseTtlWithFencingTokens`,
`CrossClientFileLocks`, `MonotonicCountersAndWatermarks`). Callers check
`profile.require(...)`, which fails closed with
`SharedMetadataError::UnsupportedCapability`.

Protocol-level read, write, and maintenance capabilities remain owned
exclusively by ADR 0018 (`crate::compat::ClientCapabilities`,
`VolumeRequirements`, `VolumeProtocol`, `client_sessions`, and publication /
maintenance fencing). No parallel version or capability model is introduced.
Backend-specific schema components are parameterized through
`crate::compat::shared_schema_components(backend)` (paired with
`ClientCapabilities::for_backend` and `VolumeRequirements::baseline_for`) so
PostgreSQL retains `payload_gc` while a non-SQL backend declares its own
components without breaking 0.2.5 wire compatibility.

### 6. Local-first invariant preserved

Mounted foreground metadata reads and writes (`lookup`, `getattr`, `readdir`,
`create`, `write`, `rename`, `unlink`, `fsync`, `flush`, `release`) **never**
call `shared_metadata` ports. Local `redb` remains the sole foreground serving
view for those operations. Shared metadata ports are called from:

1. background replication, checkpoint, session-heartbeat, lock, and
   notification workers;
2. `discover` / bootstrap and explicit `sync_metadata` / `flush_metadata`;
3. CLI admin and maintenance commands (`init`, `destroy`, `dump`/`load`,
   `mupdate`, `compatibility`, `umeta`, `volume-settings`, `snapshot`,
   `janitor`, `status`).

Cross-client hard file locks are the existing foreground exception. When
enabled, `flock` acquire and release synchronously wait for the shared backend
within the remote lock command deadline.

### 7. Typed, redacted errors and backend-neutral diagnostic aliases

`SharedMetadataError` provides explicit variants for CAS conflicts, publication
and maintenance fencing, lost leases, replay gaps, checkpoint rebootstrap,
idempotent duplicates, unsupported backend primitives, oversized events,
deadlines, cancellation, transient unavailability, and integrity failures, with
`is_retryable()` and a mapping into `crate::MetaError` that keeps today's
PostgreSQL categories: typed variants map to the matching `MetaError` (replay
gap, rebootstrap, fences that already have a `ProtocolRejection` or
`UpgradeRequiredReason`, a stale policy epoch on cutover as
`ProtocolRejection::EpochConflict`, caller vs worker-shutdown cancellation),
while lease loss, generic CAS conflicts and missing primitives become
`MetaError::Storage`, as the PostgreSQL session and lease paths report them
today. A caller that must react
to one of those (re-register a session, re-read a CAS revision) branches on
`SharedMetadataError` before converting. Arbitrary
backend text crosses the seam only through `RedactedBackendMessage`, which
strips DSNs, URIs, query strings, and credential tokens from both `Debug` and
`Display`.

For synchronization diagnostics, `shared_metadata::diagnostics` provides
backend-neutral type aliases (`SharedSyncLifecycle`, `SharedSyncStatus`,
`SharedSyncFailure`, `SharedSyncDiagnostics`, `SharedSyncPageDiagnostics`,
`SharedSyncWriteAuthorityReason`) over the existing `PgSync*` types without
renaming them, preserving existing IPC, CLI status, and
`architecture_vocabulary_test.rs` contracts.

### 8. Checkpoints, bootstrap, pruning and volume policy

`shared_metadata::checkpoints` owns the checkpoint decisions: freshness,
lease-fenced generation, compatible checkpoint selection, startup bootstrap
(download and post-download import checks), retention pruning, and volume
version policy. A backend supplies three atomic primitives through the ports:

- **Checkpoint publication** commits under a live, single-flight checkpoint
  lease and an advancing version, or commits nothing. A lost checkpoint lease
  or a superseded version is a missed turn (`None`), never success; any other
  lost lease propagates.
- **Event-log pruning** deletes complete batches up to a safe target and
  advances the durable floor in one step, fenced by the caller's maintenance
  epoch and capabilities. Every replay page read must observe the floor and
  rows atomically and fail with `RebootstrapRequired` or `ReplayGap` instead of
  returning a short page. PostgreSQL uses a shared advisory lock for readers
  and an exclusive try-lock for the pruner, so a pruner defers while a reader
  holds the lock.
- **Volume policy updates** are compare-and-set on the policy epoch.

Bootstrap import into the local store stays engine-local. Mount does not
become a mandatory full replay: a local view within the replayable window keeps
replaying events. The `studiofs mupdate` CLI reaches the cutover functions
through `SharedMetadataAdminBackend` (section 11).

### 9. Distributed lock leases, fencing, and notification lifecycle

`crates/studiofs-meta/src/shared_metadata/coordination/` owns the backend-neutral
distributed lease policies, file-lock state machine, notification-as-hint
subscription loops, and background worker lifecycle (`BackgroundWorkerRegistry`)
with no `tokio_postgres` or SQL dependencies.

#### Lease inventory

Every distributed lease family in the shared metadata protocol requires
server-enforced expiry and monotonic fencing so an expired owner can never
mutate shared state or release a successor's lease:

1. **`client_sessions`** (multi-holder, 15s heartbeat, 60s TTL, 24h inactive
   retention, monotonic `fencing_token`): extracted in session ports
   (`shared_metadata::replication::sessions`, `SharedSessionPort`).
2. **`file_lock_leases`** (shared/exclusive per-inode, `shared_owners`,
   `exclusive_owner`, strictly monotonic `generation`): extracted in lock ports
   (`shared_metadata::coordination::file_locks`, `SharedFileLockPort`).
   PostgreSQL retains `file_lock_leases` `FOR UPDATE` row locks and
   `SELECT pg_notify(...)` in `pg_engine/shared_adapter/lock_and_notify_port.rs`.
3. **`bootstrap_checkpoint_leases`** (single-flight per-volume): extracted in
   checkpoint ports (`shared_metadata::checkpoints::generation`, `SharedCheckpointPort`).
4. **`snapshot_creation_leases`, `snapshot_cleanup_leases`,
   `snapshot_policy_evaluator_leases`** (single-flight renewable fenced leases):
   cataloged in `coordination::leases::LeaseKind`; physical extraction behind
   `snapshot_ports.rs` is deferred to the lifecycle and administration adapters.
5. **`snapshot_mount_leases`** (multi-holder read-mount leases): cataloged in
   `coordination::leases::LeaseKind`; physical extraction from
   `pg_engine/snapshot_mount_leases.rs` is deferred to the lifecycle and administration adapters.
6. **Per-object payload deletion claims** (`reconcile_owner` / `reconcile_fence`):
   cataloged in `coordination::leases::LeaseKind`; physical extraction from
   `pg_engine/janitor.rs` is deferred to the lifecycle and administration adapters.
7. **Global per-volume Janitor lock**: `SharedJanitorLockPort` and its pure
   single-flight fenced lease policy (`coordination::leases`) define the
   renewable fenced lease contract required by non-SQL backends. PostgreSQL
   retains its connection-bound session advisory lock (`pg_janitor_lock_key`)
   in `pg_engine/janitor.rs`. Release keeps the token as an expired record, so
   the next acquisition advances it and an expired holder cannot release.

#### File-lock fencing and generation monotonicity

- First acquisition starts at `generation = 1`; every acquire, upgrade,
  downgrade, renewal, partial shared release, and **expiry takeover** advances
  `generation` monotonically from the prior persisted generation so a stale
  owner's generation token can never collide with a successor's lease.
- Exclusive renewal requires `owner == exclusive_owner` and exact
  `current.generation == expected_generation`. Shared renewal requires `owner`
  membership in `shared_owners` and `current.generation >= expected_generation`
  (since additional readers joining advance `generation` without fencing
  existing readers). Stale or expired owners receive `Lost` / `NotHeld` and
  never overwrite or delete a live holder's lease.

#### Notifications as hints and reconciliation

- Push subscriptions (`SharedChangeNotificationPort` /
  `SharedChangeSubscription`) deliver at-least-once hints only; Pub/Sub is
  never treated as durable truth.
- `coordination::notifications` runs an exponential reconnect loop and forces a
  safety refresh immediately after every subscribe (initial and reconnect) and
  on every `ChangeNotificationKind::Reconnected`. The file-lock loop also runs a
  due safety sweep after targeted hints so a hint stream cannot starve it.
- Metadata notifications wake `sync_metadata_with_source`, which replays
  `MetaEvent` batches including `MetaEvent::SetVolumeSettings` (trash-days,
  quota, compression) and signals VFS invalidation. Periodic fallback polling
  reconciles dropped metadata notifications and refreshes shared S3 settings
  (`apply_shared_s3_format_info` -> `SharedS3CredentialsObserver`) even for
  `umeta` S3-only rotations that emit no metadata event.
- File-lock notifications refresh the targeted inode (or all cached inodes on
  broad hints / reconnect), and periodic safety polling reconciles all cached
  inodes when a release notification is lost. On PostgreSQL the file-lock
  listener reads leases through its own single-connection pool, because
  connections it opens are driven by the listener thread's runtime.
- A renew that returns `Lost` only forgets the locally held lease while it is
  still tracked at the generation the renew used, so a stale renew racing a
  newer same-client acquire or upgrade cannot drop the live lease. An exclusive
  renew accepts a newer generation under the same owner (its own committed
  write whose reply was lost), so retries are retry-safe (each successful
  retry still advances the generation and expiry); a late `Renewed` reply is
  applied atomically and never rewinds the tracked generation or resurrects a
  released lease. A same-owner renew may extend a lease the same client later
  re-acquired or upgraded; that never crosses owners and renew mutates no data.
- PostgreSQL acquire/renew/release read the clock after `SELECT ... FOR UPDATE`,
  and `LISTEN` is bounded by the subscribe deadline.

### 10. Shared snapshot, janitor, GC, trash, settings, ACL, and crypto lifecycle policies

`crates/studiofs-meta/src/shared_metadata/lifecycle/` provides backend-neutral
helpers and contracts for Snapshot v2, Janitor/GC, recoverable trash authority,
mutable `VolumeSettings` / `umeta`, ACL projection deltas, and crypto
provisioning. The `lifecycle_modules_contain_no_postgres_or_sql` test checks
this boundary.

- **Snapshot v2 (`lifecycle/snapshot_policy.rs`)**: catalog/job/origin/retention
  parsing, lease duration validation, automatic policy generation CAS and wake
  scheduling, and the `RemoteSnapshotBackend` trait opened via
  `studiofs_meta::open_remote_snapshot_backend`. `cli/snapshot.rs` uses this
  factory after reading the shared format with `read_remote_snapshot_format_info`.
  Both operations use remote metadata directly.
  `SnapshotMountSession::from_meta_engine` resolves the volume ID through
  `MetadataConfig::shared_volume_id()`.
- **Janitor/GC (`lifecycle/janitor_policy.rs`, `janitor.rs`)** covers sweep key
  validation and eligibility evaluation. `JanitorMetadataSession` uses
  `Box<dyn JanitorRemoteBackend>`, which PostgreSQL implements with
  `PgJanitorSession`. Tests can supply a backend via `open_with_backend`.
- **Recoverable trash (`lifecycle/trash_authority.rs`)**: single-winner CAS
  transitions (`Retained -> Restored | PurgeRequested`), expiry
  `settings_revision` checks, receipt-removal rejection, and checkpoint and event
  extraction for `seed_retained_authority` during `studiofs load`.
  `run_retained_lifecycle_once` lists authority records through
  `SharedRetainedAuthorityPort` and passes them to `apply_retained_lifecycle_sweep`
  in `shared_metadata/replication/retained.rs`.
- **Mutable `VolumeSettings` & `umeta` (`lifecycle/volume_settings.rs`)**:
  pure revision CAS + `ensure_publishable` evaluation, `umeta` S3 patch
  validation, and a `SharedVolumeAdminBackend` session shared by lookup and
  mutation within one command. The session factories keep SQL and the PostgreSQL
  driver inside the adapter.
- **ACL projection (`lifecycle/acl.rs`)**: `collect_acl_projection_ops` extracts
  ordered `AclProjectionOp` deltas; PostgreSQL's `acl_rules` mirror SQL lives in
  `pg_engine/acl_projection.rs`.
- **Crypto provisioning (`lifecycle/crypto.rs`)** provides a redacted
  `VolumeCryptoKeyRecord` and `validate_volume_crypto_provisioning` for
  `cli/init.rs`. The CLI maps range failures to its PostgreSQL diagnostics.

The PostgreSQL adapter enforces payload watermark monotonicity and deletion-fence
and GC-queue pruning atomically in SQL. Snapshot retention, reachability, and
cleanup selection criteria intentionally remain atomic SQL in the PostgreSQL
adapter. The shared layer orchestrates cleanup through `SnapshotCleanupStore`.
Any new backend must implement equivalent atomic guarantees under the port
contract: payload watermark monotonicity, deletion-fence and GC-queue pruning,
snapshot pins, and snapshot retention, reachability, and cleanup selection.

The CLI refactor completed the adapter separation (section 11).

### 11. CLI administration port and adapter isolation

`crates/studiofs-meta/src/shared_metadata/admin.rs` defines
`SharedMetadataAdminBackend`, an object-safe trait with boxed futures and no
default bodies. `studiofs init`, `discover`, `destroy`, `dump`, `load`,
`compatibility`, `mupdate`, and `status` use it for every shared metadata
operation. The CLI keeps command orchestration, deadlines, prompts, and
operator messages. `dump` export and `load` restore are single coarse calls
because the restore must stay one atomic step. Typed `SharedAdminError` values
carry an operation label and the backend error class code (the SQLSTATE on
PostgreSQL) but no backend text. `MetaError` values, including
`UpgradeRequired`, pass through unchanged so callers can still downcast them.
Direct PostgreSQL admin failures report an operation label and SQLSTATE
when available, with a fixed connection diagnostic otherwise. Existing
backend diagnostics that cross the port follow §7. `init` and `destroy`
render storage, availability, and timeout diagnostics without the generic
`MetaError` category prefix. After deleting a volume, `destroy` closes the
session gracefully and reports transport failures. Dump and restore records
borrow the dump's bytes during `load`, and their `Debug` output shows byte
lengths, never serialized `FormatInfo` (which holds S3 credentials and the
metadata DSN), checkpoints, or event payloads.

PostgreSQL implements the trait in `pg_engine/admin.rs`. The SQL text, statement
order, and transaction boundaries moved unchanged from the CLI. The
composition root `lib.rs` adds `prepare_shared_metadata_dsn`,
`resolve_shared_metadata_dsn` (used by `umeta`), `connect_shared_metadata_admin`, `open_shared_metadata_admin`,
`validate_restore_schema_revisions`, and `open_janitor_remote_backend`, which
replaces the PostgreSQL branch in `JanitorMetadataSession::open`.

`lib.rs` is the only shared code that names `pg_engine`. `pg_engine/`,
`pg_dsn.rs`, and `pg_transport.rs` hold the PostgreSQL adapter.
`tokio-postgres` is a dev-dependency of the `studiofs` CLI crate. The default
`postgres` feature in `studiofs-meta` enables the adapter, driver, and TLS
dependencies. CI compiles the shared modules and local engine with
`cargo check -p studiofs-meta --no-default-features --all-targets --locked`
(production targets are PostgreSQL-free; test targets still reach the driver
through the `studiofs-test-support` dev-dependency). The persisted
PostgreSQL backend variant remains readable and its factories return
`MetaError::PostgresSupportDisabled` in that build. The source scans
`shared_and_domain_modules_have_no_postgres_dependencies` (in
`pg_engine_test_layout.rs`) and
`cli_production_code_has_no_postgres_driver_or_adapter_dependency` (in
`architecture_vocabulary_test.rs`) enforce this boundary.
[backend-adapter-guide.md](../architecture/backend-adapter-guide.md) lists the
traits and files a new backend must implement.

## Consequences

- **No foreground regression:** Local `redb` serving and offline write
  authority are untouched; PostgreSQL implements the new ports in session ports and
  lock ports without adding remote round trips or exceeding the 14-statement
  publication budget.
- **No consistency weakening for non-SQL backends:** A Redis/Kvrocks adapter
  cannot weaken publication fencing, maintenance fencing, idempotent trash
  receipts, or monotonic watermarks; any missing primitive fails closed.
- **Zero new dependencies and zero wire drift:** Reuses existing domain types
  (`FormatInfo`, `MetaEvent`, `VolumeProtocol`, `VolumeSettings`,
  `ClientSession`, `BootstrapCheckpointDescriptor`, `FileLockLease`) and
  `tokio_util::sync::CancellationToken`.
- **Phased extraction:** the shared metadata contract establishes the contracts and backend
  parameterization; the session adapter extracts the replication coordinator; lock ports
  extracts file locks, leases, and change notifications; CLI admin ports
  follow without breaking existing 0.2.5 clients.
