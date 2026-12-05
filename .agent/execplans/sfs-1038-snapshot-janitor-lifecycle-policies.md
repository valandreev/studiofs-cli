# Extract Shared Snapshot, Janitor, GC, Encryption, and Volume Lifecycle Policies (SFS-1038)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds.

This document is maintained in accordance with `.agent/PLANS.md` from the repository root. It builds on the checked-in predecessor plans `.agent/execplans/sfs-1035-replication-coordinator.md`, `.agent/execplans/sfs-1036-checkpoints-bootstrap-pruning.md`, and `.agent/execplans/sfs-1037-lock-lease-notification.md`, as well as `docs/adr/0019-backend-neutral-shared-metadata-protocol.md` and `docs/architecture/shared-metadata-protocol.md`.

## Purpose / Big Picture

StudioFS serves mounted filesystem operations locally from `redb` while a shared metadata backend coordinates snapshots, garbage collection (Janitor), recoverable trash authority, mutable volume settings, ACL mirroring, and encryption/volume identity. Before this change, backend-independent policies for Snapshot v2 (catalog/job parsing, lease duration validation, retention/cleanup eligibility, automatic policy scheduling and generation CAS, reachability pinning), Janitor/GC (deletion-fence pruning, monotonic payload upload watermark rules, sweep key validation, eligibility evaluation, and `JanitorMetadataSession` backend coupling), recoverable trash authority transitions (`trash_entry_authority` single-winner CAS, `check_expiry_revision`, `reject_receipt_removal`, `seed_retained_authority`), mutable `VolumeSettings` / `umeta` updates, ACL projection extraction, and crypto key/volume identity validation were embedded directly in `crates/studiofs-meta/src/pg_engine/` or executed via direct SQL in `crates/studiofs/src/cli/{volume_settings.rs, umeta.rs}` and direct `PgSnapshotBackend` usage in `crates/studiofs/src/cli/snapshot.rs`.

The shared lifecycle modules provide catalog parsing, policy scheduling, sweep key validation, Janitor eligibility, trash authority transitions, settings CAS, ACL projection, and crypto provisioning helpers. `JanitorMetadataSession` uses the backend-neutral `JanitorRemoteBackend` trait. The snapshot CLI uses a remote backend factory that avoids opening live `redb`. The volume settings CLI and `umeta` use one admin session per command through the adapter.

The PostgreSQL adapter enforces watermark monotonicity, deletion-fence and GC-queue pruning, snapshot reachability pins and mount admission, retention expiry, and cleanup lease blockers atomically in SQL. Future backends must provide equivalent atomic guarantees under the port contracts.

## Progress

- [x] (2026-12-05 17:45Z) Created feature branch `feature/sfs-1038-extract-shared-snapshot-janitor-gc` from `d56168d8`. Audited `pg_engine/*`, `shared_metadata/*`, `janitor.rs`, `snapshot_ports.rs`, `cli/volume_settings.rs`, `cli/umeta.rs`, `cli/snapshot.rs`, `cli/smount.rs`, `cli/mount/session.rs`, `cli/init.rs`. Verified baseline `cargo test -p studiofs-meta --lib shared_metadata` passes (84 passed).
- [x] (2026-12-05 17:48Z) Wrote initial living ExecPlan at `.agent/execplans/sfs-1038-snapshot-janitor-lifecycle-policies.md`.
- [x] (2026-12-05 17:54Z) Phase 1 (`2c92f805`): Created `crates/studiofs-meta/src/shared_metadata/lifecycle/` (`snapshot_policy.rs`, `janitor_policy.rs`, `trash_authority.rs`, `volume_settings.rs`, `acl.rs`, `crypto.rs`) with 20 new unit tests + `lifecycle_modules_contain_no_postgres_or_sql` source scan (`shared_metadata`: 104 passed, clippy clean).
- [x] (2026-12-05 18:01Z) Phase 2 (`cd32afda`): Delegated `pg_engine/{retained.rs, volume_settings.rs, shared_adapter.rs, acl_projection.rs, snapshot_jobs.rs, snapshot_cleanup.rs, snapshot_policy.rs, snapshot_mount_leases.rs, janitor.rs}` to `shared_metadata::lifecycle`, generalized `JanitorMetadataSession` over `JanitorRemoteBackend` with in-memory test, and added `open_remote_snapshot_backend` / `open_shared_volume_admin_backend` factories in `lib.rs`.
- [x] (2026-12-05 18:08Z) Phase 3 (`da77e0e3`): Removed direct SQL, `tokio_postgres`, and `PgSnapshotBackend` coupling from `crates/studiofs/src/cli/{volume_settings.rs, umeta.rs, snapshot.rs}`, generalized `SnapshotMountSession::from_meta_engine` via `MetadataConfig::shared_volume_id()`, and reused `lifecycle::crypto` in `cli/init.rs`.
- [x] (2026-12-05 18:10Z) Phase 4: Updated `docs/architecture/shared-metadata-protocol.md`, ADR 0019 Section 10, and this ExecPlan; ran all formatting, check, clippy, and focused test gates.

## Surprises & Discoveries

- Observation: `acl_rules` mirror SQL was already moved out of `pg_engine/metadata_io.rs` into `pg_engine/shared_adapter.rs` (lines 862-907) during SFS-1035.
  Evidence: `rg -n "acl_rules" crates/studiofs-meta/src/pg_engine/` matched only `schema.rs`, `startup_schema.rs`, and `shared_adapter.rs:871-904`. Extracting pure `AclProjectionOp` extraction into `shared_metadata/lifecycle/acl.rs` and the PG mirror SQL into `pg_engine/acl_projection.rs` cleanly completes the separation.
- Observation: `.env` is not present in this worktree (`Test-Path .env` returned `False`), so live PostgreSQL ignored tests are environment-gated here and must be reported explicitly as skipped due to missing `.env` / PostgreSQL service.
  Evidence: `Test-Path .env` -> `False`.

## Decision Log

- Decision: Place all newly extracted backend-independent lifecycle policies under `crates/studiofs-meta/src/shared_metadata/lifecycle.rs` with six focused submodules (`snapshot_policy.rs`, `janitor_policy.rs`, `trash_authority.rs`, `volume_settings.rs`, `acl.rs`, `crypto.rs`), mirroring `replication/`, `checkpoints/`, and `coordination/`.
  Rationale: Keeps `shared_metadata/` consistent with SFS-1035/1036/1037, makes SQL-free enforcement trivial via a source-scan test, and avoids bloating `ports.rs` or `types.rs`.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Generalize `JanitorMetadataSession` via an object-safe `JanitorRemoteBackend` trait in `crates/studiofs-meta/src/janitor.rs` (implemented by `PgJanitorSession` in `pg_engine/janitor.rs`) while keeping `JanitorMetadataSession::open(path)` backward-compatible and adding `JanitorMetadataSession::open_with_backend(...)`.
  Rationale: Preserves all existing `cli/janitor.rs` call sites without churn while removing direct `PgJanitorSession` coupling from `janitor.rs` and enabling in-memory/non-SQL backend testing.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Expose a backend-neutral `RemoteSnapshotBackend` trait (supertrait of `SnapshotJobStore + SnapshotSourceReader + SnapshotPolicyStore + SnapshotMountStore` plus `validate_snapshot_volume_context`) and factory `open_remote_snapshot_backend(format_info: &FormatInfo)` that never opens local `redb`.
  Rationale: Replaces direct `PgSnapshotBackend` usage in `crates/studiofs/src/cli/snapshot.rs` while preserving the invariant that snapshot CLI commands must not open a live volume's `redb` database a second time.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Provide a backend-neutral `SharedVolumeLifecycleClient` (backed by `PgSharedMetadataAdapter` / PG short-lived session helpers for PostgreSQL) in `shared_metadata::lifecycle::volume_settings` for `cli/volume_settings.rs` and `cli/umeta.rs`, keeping `SharedVolumeSettingsPort` and `SharedVolumeBootstrapPort` free of default method bodies.
  Rationale: Eliminates all `tokio_postgres` imports and raw SQL from `cli/volume_settings.rs` and `cli/umeta.rs` while keeping short-lived CLI publication session semantics and timeout/redaction behavior identical.
  Date/Author: 2026-12-05 / Antigravity

### Review round 1

- Restored legacy sweep checkpoint admission, CLI command deadlines and error mapping, UUID validation order, init provisioning bounds, and retained receipt removal error order.
- Kept lookup and publication on the same PostgreSQL session. `umeta` starts its timeout after connecting. Both commands close and join the connection task after the timed operation.
- Removed unused Rust duplicates for watermark advancement, deletion-fence and GC-queue pruning, payload ID decomposition, snapshot pinning, mount admission, retention expiry and cleanup blockers, and publication receipt lookup. Their tests and orphaned types/constants were removed. The PostgreSQL SQL enforcing these guarantees was preserved.
- Used direct snapshot trait coercion and reused `VolumeSettingsChange::Initial` in PostgreSQL init.
- Formatting, diff checks, and Clippy for `studiofs-meta`, `studiofs-vfs`, and `studiofs` passed. Focused metadata tests passed for `shared_metadata` (100), `janitor` (7), `snapshot` (100), and `trash` (12). Focused CLI tests passed for `umeta` (5), `volume_settings` (1), `snapshot` (39), and `init` (12). Live PostgreSQL results are recorded in Outcomes & Retrospective.

### Review round 2

- Stream retained receipt records from checkpoint xattrs, borrowing each payload through its insert. The new precedence test reproduces the regression on the eager implementation and checks that the first record's inode range error precedes a later JSON decode error.
- Read the shared snapshot format and verify the local identity hint before opening the PostgreSQL command pool. Restore the local-only, missing binding, and PostgreSQL identity diagnostics.
- Preserve the UUID mismatch and original driver diagnostics for reads of shared volume settings. Map typed crypto provisioning range errors to the original PostgreSQL diagnostics in `init`.
- Remove the unused volume identity helper and its test. Verify the ADR section 10 usage claims against their callers and update the documentation.
- Formatting, diff checks, and Clippy passed for the requested scope. Focused metadata tests passed for `shared_metadata` (99), `trash` (12), `retained` (39), and `snapshot` (100). Focused CLI tests passed for `snapshot` (39), `volume_settings` (1), `umeta` (5), and `init` (12). Live PostgreSQL results are recorded in Outcomes & Retrospective.

### Review round 3

- Use the same 60-second deletion claim lease in the CLI's S3 deletion guard and both PostgreSQL claim paths.
- Move the retained receipt decoder to the backend-neutral trash module, preserving validation and error mapping.
- Restore the PostgreSQL connection warning and include connection shutdown in the 30-second `volume_settings` deadline. `umeta` keeps the timeout scope from `main`.
- Stream ACL projection operations in event order with borrowed principals.
- Formatting, diff checks, and Clippy passed for the requested scope. Focused metadata tests passed for `shared_metadata` (99), `janitor` (7), `trash` (12), `retained` (39), `acl` (6), and `redb_engine::retained` (25). Focused CLI tests passed for `janitor` (59), `volume_settings` (1), and `umeta` (5).

### Code review (/code-review)

- Removed the unread `name`, `uuid`, and `encryption_enabled` fields from `VolumeIdentityProvisioning` and the matching `validate_volume_crypto_provisioning` parameters. `ACTIVE_CRYPTO_KEY_STATE` is now `pub(crate)`. `init` keeps its PostgreSQL range diagnostics.
- `JanitorMetadataSession::open_with_backend` is `#[cfg(test)]` because only tests call it; `open` is unchanged.
- `pg_engine/snapshot_policy.rs`, `snapshot_jobs.rs`, and `snapshot_cleanup.rs` call the lifecycle functions by their real names instead of `as` aliases.
- Renamed `DEFAULT_JANITOR_DELETION_CLAIM_LEASE_SECS` to `JANITOR_DELETION_CLAIM_LEASE_SECS` because nothing overrides it.
- Reworded the `cli/snapshot.rs` module doc to be backend-neutral.
- ADR 0019 section 10 now lists every atomic guarantee a new backend must provide and the PostgreSQL-only seams deferred to SFS-1039.
- Skipped: the Middle Man forwarding in `impl RemoteSnapshotBackend for PgSnapshotBackend`, and the four `MetadataBackend` to PostgreSQL binding checks with distinct error texts. Both stay as they are so the messages remain exact.
- `cargo fmt --all`, `git diff --check`, workspace Clippy (default and `--all-features`), and `RUSTDOCFLAGS=-Dwarnings cargo doc --workspace --no-deps` passed. Focused metadata tests passed for `shared_metadata` (99), `janitor` (7), and `snapshot` (100). Focused CLI tests passed for `init` (12), `snapshot` (39), and `janitor` (59).

## Outcomes & Retrospective

The shared lifecycle modules cover snapshot catalog and job parsing, automatic policy scheduling, Janitor eligibility and sweep key validation, retained-entry transitions, mutable volume settings, ACL extraction, and crypto provisioning. `lifecycle_modules_contain_no_postgres_or_sql` checks the module boundary.

`JanitorMetadataSession` is generalized over `Box<dyn JanitorRemoteBackend>` (verified with an in-memory backend unit test), `cli/snapshot.rs` uses `studiofs_meta::open_remote_snapshot_backend` without opening live local `redb`, `cli/volume_settings.rs` and `cli/umeta.rs` have zero direct SQL or `tokio_postgres` imports, and PostgreSQL retains all SQL queries, schema, triggers, and advisory locks inside `pg_engine` with zero persisted format or schema changes.

Snapshot retention, reachability, and cleanup selection criteria intentionally remain atomic SQL in the PostgreSQL adapter. The shared layer orchestrates cleanup through `SnapshotCleanupStore`. Any new backend must implement equivalent atomic selection criteria under the port contract. SFS-1039 tracks completion of adapter separation.

Live PostgreSQL results on `e47d3a08`: `cargo test -p studiofs-meta pg_engine::tests:: --lib -- --ignored --test-threads=1 --skip checkpoint_scalability` passed 248 tests. `cargo test -p studiofs --bin studiofs cli:: -- --ignored --test-threads=1` passed 13 tests; 8 Janitor process tests failed only because `target/debug/studiofs.exe` had not been built. After `cargo build -p studiofs`, `cli::janitor::tests:: --ignored` passed 12 tests. On GitHub, every required check passed except Quality gates, which failed on broken `cargo doc` intra-doc links; `0fc3dd3e` fixed them.

## Context and Orientation

### Inventory of PG-Coupled Call Sites

1. **Snapshot v2 catalog, jobs, cleanup, policy, mount leases, and CLI backend**:
   - `crates/studiofs-meta/src/pg_engine/snapshot_jobs.rs:20-100`: `lease_millis`, `parse_creation_state`, `parse_lifecycle`, `parse_origin`, `parse_retention`.
   - `crates/studiofs-meta/src/pg_engine/snapshot_cleanup.rs:18-29, 133-160`: `lease_millis`, retention expiry selection (`lifecycle == 'ready' && ready_at.is_some() && expires_at <= now`), active mount/creation lease blocker checks.
   - `crates/studiofs-meta/src/pg_engine/snapshot_policy.rs:49-160`: `retention_seconds`, `lease_millis`, `next_poll`, `next_policy_wake`, `parse_policy_row`, generation CAS check.
   - `crates/studiofs-meta/src/pg_engine/snapshot_mount_leases.rs:12-23, 112-145`: `lease_millis`, Ready + unexpired mount admission check.
   - `crates/studiofs-meta/src/pg_engine/janitor.rs:22-43`: `SNAPSHOT_PIN_QUERY` reachability pin rule (`cut_version >= start_version && (end_version.is_none() || cut_version < end_version)` and `creating | ready | (deleting && active_mount_lease)`).
   - `crates/studiofs/src/cli/snapshot.rs:19, 213, 245-287`: direct `PgSnapshotBackend`, `PgMetaEngine::open_snapshot_backend`, `pg_engine::read_shared_volume_format_info`.
   - `crates/studiofs-vfs/src/snapshot_mount.rs:329-354` & `crates/studiofs/src/cli/mount/session.rs:1406-1431`: `SnapshotMountSession::from_meta_engine` checks `format_info.metadata.postgres` directly.

2. **Janitor, GC eligibility, deletion-fence pruning, and monotonic payload watermarks**:
   - `crates/studiofs-meta/src/janitor.rs:14-15, 131, 150-175, 253-289, 345-368, 431-434`: hardcoded `JANITOR_DELETION_CLAIM_LEASE_SECS` from `pg_engine::snapshot_reachability`, field `postgres: PgJanitorSession`, `MetadataBackend::Postgres` check, `LOCAL_PG_*` counters.
   - `crates/studiofs-meta/src/pg_engine/janitor.rs:123-160, 1135-1194`: `PgJanitorProtection`, `canonical_sweep_object_id`, `safe_sweep_key`, `prune_object_deletion_fences` (`BATCH_ROWS = 1_024`, `MAX_BATCHES = 64`, prunable states `delete_pending`/`deleted` with `reconcile_owner IS NULL && last_error IS NULL && below_watermark`, acknowledged queue row pruning).
   - `crates/studiofs-meta/src/pg_engine/snapshot_reachability.rs:44-60, 634-665`: `below_payload_watermark` (`id >> 39`, `id & 549755813887`), `pruned_fence`, `publish_pending_payload_watermark` via `SharedAllocatorPort::advance_payload_upload_watermark`.

3. **Recoverable trash authority**:
   - `crates/studiofs-meta/src/pg_engine/retained.rs:20-251`: `apply_retained_authority` (single-winner CAS: `current.state == Retained && incoming.revision == 1 && transitioned == incoming`, initial admission `state == Retained && revision == 0`), `check_expiry_revision`, `seed_retained_authority` (checkpoint xattr extraction + event replay of `SetVolumeSettings`), `reject_receipt_removal`.
   - `crates/studiofs-meta/src/pg_engine/shared_adapter.rs:925-935`: idempotent `trash_publication_receipts` check/insert.
   - `crates/studiofs-meta/src/pg_engine/retained.rs:263-325`: `run_retained_lifecycle_once` already delegates candidate processing to `shared_metadata::replication::retained::apply_retained_lifecycle_sweep` via `SharedRetainedAuthorityPort`.

4. **Mutable `VolumeSettings` and `umeta`**:
   - `crates/studiofs-meta/src/pg_engine/volume_settings.rs:82-110, 220-298, 507-602, 628-700`: `compare_and_set_*`, `set_shared_initial_volume_settings`, `update_volume_settings_in_tx_detailed`, `update_shared_s3_settings_with_fence`.
   - `crates/studiofs/src/cli/volume_settings.rs:38-154`: direct `tokio_postgres::Client`, `SELECT uuid, volume_settings ...`, `pg_engine::set_shared_*`.
   - `crates/studiofs/src/cli/umeta.rs:8-9, 160-202`: direct `connect_studiofs_postgres`, `SELECT v.vol, v.uuid, ms.format_info ...`, `pg_engine::update_shared_s3_settings`.

5. **ACL projection**:
   - `crates/studiofs-meta/src/pg_engine/shared_adapter.rs:862-907`: inline `INSERT INTO acl_rules` / `DELETE FROM acl_rules` loop inside `publish_event_batch`.

6. **Crypto key and volume identity policy**:
   - `crates/studiofs/src/cli/init.rs:328-343, 394-410`: inline `ActiveCryptoKeyRow`, `ACTIVE_CRYPTO_KEY_STATE`, range/validation checks for `block_size`, `active_key_id`, `format_version`.
   - `crates/studiofs-meta/src/pg_engine/snapshot_control.rs` & `volume_settings.rs`: repeated volume UUID/name identity match validation.

## Plan of Work

1. **Phase 1**: Create `crates/studiofs-meta/src/shared_metadata/lifecycle.rs` and its six submodules (`snapshot_policy.rs`, `janitor_policy.rs`, `trash_authority.rs`, `volume_settings.rs`, `acl.rs`, `crypto.rs`), plus `JanitorRemoteBackend` and `RemoteSnapshotBackend` trait contracts. Add in-memory unit tests for every pure policy and a source-scan test verifying zero `tokio_postgres` or SQL in `shared_metadata/lifecycle/`.
2. **Phase 2**: Wire `pg_engine` adapters (`retained.rs`, `volume_settings.rs`, `acl_projection.rs`, `shared_adapter.rs`, `snapshot_jobs.rs`, `snapshot_cleanup.rs`, `snapshot_policy.rs`, `snapshot_mount_leases.rs`, `snapshot_control.rs`, `janitor.rs`) and `crates/studiofs-meta/src/janitor.rs` to delegate to `shared_metadata::lifecycle`.
3. **Phase 3**: Refactor `crates/studiofs/src/cli/{volume_settings.rs, umeta.rs, snapshot.rs, mount/session.rs, init.rs}` and `crates/studiofs-vfs/src/snapshot_mount.rs` to use the backend-neutral factories and lifecycle clients with zero direct SQL or `PgSnapshotBackend` references.
4. **Phase 4**: Update `docs/architecture/shared-metadata-protocol.md` and `docs/adr/0019-backend-neutral-shared-metadata-protocol.md`, finalize this ExecPlan, and run all validation gates.

## Concrete Steps

All commands run from the worktree root `C:\Users\valen\.t3\worktrees\studiofs-cli\t3-9ac422bc-576a05d94bcf6715`:

    cargo fmt --all -- --check
    cargo check -p studiofs-meta --all-targets
    cargo check -p studiofs-vfs --all-targets
    cargo check -p studiofs --all-targets
    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo clippy -p studiofs --all-targets -- -D warnings
    cargo test -p studiofs-meta --lib shared_metadata
    cargo test -p studiofs-meta --lib janitor
    cargo test -p studiofs-meta --lib snapshot
    cargo test -p studiofs-meta --lib trash
    cargo test -p studiofs --bin studiofs umeta
    cargo test -p studiofs --bin studiofs smount
    cargo test -p studiofs --bin studiofs snapshot
    git diff --check

## Validation and Acceptance

- `rg "tokio_postgres|SELECT |INSERT |UPDATE |DELETE " crates/studiofs-meta/src/shared_metadata/lifecycle crates/studiofs-meta/src/janitor.rs crates/studiofs/src/cli/volume_settings.rs crates/studiofs/src/cli/umeta.rs` returns no matches.
- `rg "PgSnapshotBackend" crates/studiofs/src/cli/snapshot.rs crates/studiofs/src/cli/smount.rs crates/studiofs/src/cli/mount/session.rs` returns no matches.
- All focused `cargo test`, `cargo check`, `cargo clippy`, `cargo fmt --all -- --check`, and `git diff --check` commands pass with nonzero test counts.
- Environment-gated PostgreSQL ignored tests are reported explicitly when `.env` / PostgreSQL is unavailable.

## Idempotence and Recovery

All changes are pure refactorings and additive backend-neutral modules with no database schema or persisted format changes. Each phase is committed independently and validated before advancing.

## Artifacts and Notes

(Recorded as phases complete.)

## Interfaces and Dependencies

In `crates/studiofs-meta/src/shared_metadata/lifecycle/`:
- `snapshot_policy.rs` provides `RemoteSnapshotBackend`, snapshot state parsing, lease duration checks, policy generation CAS, and wake scheduling.
- `janitor_policy.rs` provides claim and batch sizing, remote protection inputs, sweep key checks, and `evaluate_janitor_eligibility`.
- `trash_authority.rs` provides retained authority transitions, revision checks, receipt removal candidates, and checkpoint/event seeding helpers.
- `volume_settings.rs` provides `VolumeSettingsChange`, revision CAS, S3 patch application, and the `SharedVolumeAdminBackend` session contract.
- `acl.rs`: `AclProjectionOp`, `collect_acl_projection_ops`.
- `crypto.rs`: `ACTIVE_CRYPTO_KEY_STATE`, `VolumeCryptoKeyRecord`, `VolumeIdentityProvisioning`, `validate_volume_crypto_provisioning`.

In `crates/studiofs-meta/src/janitor.rs`:
- `JanitorRemoteBackend` trait (implemented by `PgJanitorSession` and usable by in-memory/non-SQL backends).
- `JanitorMetadataSession::open_with_backend` in addition to `JanitorMetadataSession::open`.
