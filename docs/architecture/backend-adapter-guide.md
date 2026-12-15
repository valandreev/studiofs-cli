# Shared Metadata Backend Adapter Guide

> **Status:** adapter separation. This page describes the module boundary after the
> PostgreSQL adapter separation (ports through CLI integration). It lists what a
> future non-PostgreSQL shared metadata backend must implement. PostgreSQL is
> still the default and only production backend; no Redis/Kvrocks code exists.

Read [ADR 0019](../adr/0019-backend-neutral-shared-metadata-protocol.md) and
[shared-metadata-protocol.md](./shared-metadata-protocol.md) first. They define
the per-operation invariants every adapter must keep.

## 1. Layering

Dependency direction is `domain <- ports <- application <- adapters`. Mounted
foreground metadata operations use local `redb` only and never reach an
adapter. The `lib.rs` composition root is the only shared code that names
`pg_engine`.

```mermaid
flowchart TB
    subgraph CLI["crates/studiofs (CLI binary)"]
        admin_cmds["init, discover, destroy, dump/load,<br/>compatibility, mupdate, status"]
        settings_cmds["trash-days, quota, compression, umeta"]
        snapshot_cmds["snapshot, smount"]
        janitor_cmd["janitor"]
        mount_cmd["mount"]
    end

    subgraph ROOT["studiofs-meta composition root (lib.rs)"]
        factories["open_meta_engine_with_options<br/>connect/open_shared_metadata_admin<br/>open_shared_volume_admin_backend<br/>open_remote_snapshot_backend<br/>open_janitor_remote_backend"]
    end

    subgraph NEUTRAL["backend-neutral (no tokio_postgres, no pg_engine)"]
        ports["shared_metadata/ports.rs<br/>SharedEventLogPort, SharedCheckpointPort,<br/>SharedSessionPort, SharedFileLockPort, ..."]
        admin_port["shared_metadata/admin.rs<br/>SharedMetadataAdminBackend"]
        lifecycle["shared_metadata/lifecycle/*<br/>SharedVolumeAdminBackend,<br/>RemoteSnapshotBackend"]
        maint["janitor.rs JanitorRemoteBackend<br/>snapshot_ports.rs stores"]
        app["shared_metadata/replication,<br/>checkpoints, coordination<br/>(coordinator, policies, workers)"]
        domain["schema, events, snapshot, trash, compat,<br/>version, volume_protocol, client_sessions"]
        local["redb_engine (local serving view)"]
    end

    subgraph PG["PostgreSQL adapter"]
        pg_engine["pg_engine.rs + pg_engine/*.rs<br/>SQL, schema, migrations, triggers,<br/>advisory locks, LISTEN/NOTIFY"]
        pg_conn["pg_dsn.rs, pg_transport.rs"]
    end

    subgraph NEXT["future adapter (not implemented)"]
        kv["kv_engine/* implementing the same traits"]
    end

    admin_cmds --> factories
    settings_cmds --> factories
    snapshot_cmds --> factories
    janitor_cmd --> factories
    mount_cmd --> factories
    factories --> pg_engine
    factories -.-> kv
    pg_engine --> ports
    pg_engine --> admin_port
    pg_engine --> lifecycle
    pg_engine --> maint
    pg_engine --> app
    pg_engine --> pg_conn
    kv -.-> ports
    kv -.-> admin_port
    kv -.-> lifecycle
    kv -.-> maint
    app --> ports
    app --> domain
    app --> local
    ports --> domain
    admin_port --> domain
    lifecycle --> domain
```

## 2. What a new adapter implements

Each row names the backend-neutral trait, where it is declared, and the
PostgreSQL file that implements it today. A new adapter provides one
implementation per row.

The ADR 0019 shared metadata ports in `shared_metadata/ports.rs` and the CLI
administration port `SharedMetadataAdminBackend` have no default method
bodies, so a missing operation fails to compile. Other traits in the table do
have defaults. A new adapter must still review each default below and override
it where the default would be wrong for a replicated shared backend:

- `MetaEngineCore` (`engine.rs`): the scratch-layer methods
  (`create_scratch_entry` through `ensure_known_file_lock_monitoring`), which
  default to "unsupported" or no-op behavior;
- `MetaInodes`: `logical_usage`, `next_inode_ids`, `get_attrs_batch`,
  `list_inode_attrs`;
- `MetaFsOps`: `rmdir`, `rename`, `link`;
- `MetaPayloadObjects`: the regular-file overlay publication methods and
  `compact_fragmented_regular_file_chunks`;
- `MetaGc`: local storage compaction and diagnostics, pending deletions,
  regular-file recovery, and the referenced-object queries;
- `MetaReplication`: `note_open_handle`, `metadata_invalidation_notifier`,
  `take_invalidation_batches`, `metadata_invalidation_diagnostics`,
  `metadata_checkpoint_freshness_diagnostics`, `metadata_coherence_progress`,
  `local_outbound_ack_snapshot`, `pg_sync_status`, `pg_sync_diagnostics`,
  `prepare_for_close`;
- `MetaEngine`: `register_shared_s3_credentials_observer`, `retained_store`,
  and the snapshot store accessors (`snapshot_job_store`,
  `snapshot_source_reader`, `snapshot_mount_store`, `snapshot_cleanup_store`,
  `snapshot_policy_store`), which default to "not available";
- `snapshot_ports.rs`: `UploadedFragmentLedger::{begin_fragment_uploads,
  confirm_fragment_uploads, report_quiescent_payload_upload_watermark}`,
  `SnapshotJobStore::list_catalog`, `SnapshotPayloadReader::stat_and_read_batch`,
  and `SnapshotArtifactStore::list_locators`.

| Concern | Trait (declared in) | PostgreSQL implementation |
| --- | --- | --- |
| Volume bootstrap, cutover readiness, policy epoch CAS | `SharedVolumeBootstrapPort` (`shared_metadata/ports.rs`) | `pg_engine/shared_adapter.rs` |
| Atomic event-batch publication (14-statement budget on PostgreSQL) | `SharedEventLogPort` | `pg_engine/shared_adapter.rs` |
| Checkpoint publish, lease, replay floor and pruning | `SharedCheckpointPort` | `pg_engine/shared_adapter/checkpoint_port.rs` |
| Client session leases and fencing tokens | `SharedSessionPort` | `pg_engine/shared_adapter.rs` |
| Cross-client file locks | `SharedFileLockPort` | `pg_engine/shared_adapter/lock_and_notify_port.rs` |
| Change notifications (hints only) | `SharedChangeNotificationPort`, `SharedChangeSubscription` | `pg_engine/shared_adapter/lock_and_notify_port.rs` |
| Allocators and payload upload watermark | `SharedAllocatorPort` | `pg_engine/shared_adapter.rs` |
| Volume settings CAS | `SharedVolumeSettingsPort` | `pg_engine/shared_adapter.rs` |
| Recoverable trash authority | `SharedRetainedAuthorityPort` | `pg_engine/shared_adapter.rs` |
| Global Janitor lock | `SharedJanitorLockPort` | connection-bound advisory lock in `pg_engine/janitor.rs` |
| CLI admin commands (init, discover, destroy, dump/load, compatibility, mupdate, status) | `SharedMetadataAdminBackend` (`shared_metadata/admin.rs`) | `pg_engine/admin.rs` |
| `trash-days`, `quota`, `compression`, `umeta` | `SharedVolumeAdminBackend` (`shared_metadata/lifecycle/volume_settings.rs`) | `pg_engine/volume_settings.rs` |
| Snapshot v2 CLI and mounts | `RemoteSnapshotBackend` (`shared_metadata/lifecycle/snapshot_policy.rs`) plus `SnapshotJobStore`, `SnapshotSourceReader`, `SnapshotPolicyStore`, `SnapshotMountStore`, `SnapshotCleanupStore`, `UploadedFragmentLedger` (`snapshot_ports.rs`) | `pg_engine/snapshot_{jobs,control,policy,mount_leases,cleanup,reachability}.rs` |
| Destructive Janitor GC | `JanitorRemoteBackend` (`janitor.rs`) | `pg_engine/janitor.rs` |
| Replicated metadata engine | `MetaEngine` and its capability traits (`engine.rs`) | `pg_engine.rs`, `pg_engine/{engine_core,local_traits,replication_api}.rs` delegating to the `shared_metadata::replication` coordinator |
| Transport and DSN handling | none (adapter-private) | `pg_dsn.rs`, `pg_transport.rs`, `pg_engine/runtime.rs` |
| Schema, migrations, server-side fences | none (adapter-private) | `pg_engine/{schema,migrations,startup_schema,sql}.rs` |

A new backend also needs:

- a `MetadataBackend` variant and binding in `schema.rs`. This changes the
  persisted `FormatInfo` and must follow
  [persisted-format-compatibility.md](../persisted-format-compatibility.md);
- a branch in each `lib.rs` factory listed in section 1;
- its `SharedBackendProfile` (`shared_metadata/capabilities.rs`) and schema
  components through `compat::shared_schema_components`.

## 3. Boundary gates

- `shared_and_domain_modules_have_no_postgres_dependencies`
  (`crates/studiofs-meta/tests/pg_engine_test_layout.rs`) scans
  `shared_metadata/**`, `redb_engine/**`, and the domain modules for
  the words `tokio_postgres`, `postgres_types`, `pg_engine`, `pg_transport`,
  `pg_dsn`, `classify_postgres_error`, `PgMetaEngine`, `PgSnapshotBackend`,
  `PgJanitorSession`, and `connect_studiofs_postgres`. It skips comments and inline
  `#[cfg(test)] mod tests { ... }` blocks and continues scanning after them.
- `coordination_modules_contain_no_postgres_or_sql` and
  `lifecycle_modules_contain_no_postgres_or_sql`
  (`shared_metadata/tests.rs`) also reject SQL keywords.
- `cli_production_code_has_no_postgres_driver_or_adapter_dependency` and
  `studiofs_binary_keeps_postgres_driver_out_of_production_dependencies`
  (`crates/studiofs/tests/architecture_vocabulary_test.rs`) keep the CLI on the
  ports. The CLI scan rejects `tokio_postgres`, `pg_engine`, `pg_dsn`,
  `pg_transport`, `connect_studiofs_postgres`, `ensure_studiofs_database`,
  `resolve_studiofs_pg_dsns`, `PgMetaEngine`, `PgSnapshotBackend`, and
  `PgOpenOptions` outside `#[cfg(test)]` items. It skips only
  `cli/pg_test_schema.rs` and `cli/janitor/tests/`, and
  `test_only_cli_files_are_declared_only_under_cfg_test` proves those are
  declared only under `cfg(test)`. `tokio-postgres` is only a dev-dependency of
  `crates/studiofs`, so the compiler also rejects direct production imports
  from the driver there.
- The default `postgres` feature selects the adapter, PostgreSQL driver and
  TLS dependencies. CI runs `cargo check -p studiofs-meta --no-default-features --all-targets --locked`
  to compile the shared modules and local engine without those dependencies.
  The feature is off for the library and its production code; test targets
  still reach `tokio-postgres` through the `studiofs-test-support`
  dev-dependency, so the compile-time guarantee covers production targets only.
  A PostgreSQL backend request in that build returns a typed
  `MetaError::PostgresSupportDisabled`.

Direct PostgreSQL admin failures carry an operation label and SQLSTATE when
available. Connection failures carry a fixed diagnostic. The CLI retains typed
metadata errors such as `UpgradeRequired`. Existing backend diagnostics that
cross the port are subject to ADR 0019 §7 redaction.

## 4. Parity measurements

Measured on branch `feature/sfs-1039-finish-postgresql-adapter-separation-and`.

| Measure | Before adapter separation (`3911558b`) | After adapter separation |
| --- | --- | --- |
| PostgreSQL references in CLI production code (the terms the CLI scan rejects) | 48 in 8 files | 0 |
| Inline SQL statements in CLI production code | 26 | 0 |
| `tokio-postgres` in `crates/studiofs` `[dependencies]` | yes | no (dev-dependency only) |
| Production lines naming `pg_engine::` in shared/domain modules | 10 in 4 files (`janitor.rs`, `redb_engine/{format,replication,snapshots}.rs`) | 0 |
| Backend-neutral `shared_metadata` (including `shared_metadata.rs`) | 38 files | 39 files, 20,657 lines |
| PostgreSQL adapter files in `pg_engine/` (excluding `tests/`) | 36 files | 37 files, 24,858 lines including `pg_engine.rs`, plus 860 lines in `pg_dsn.rs` and `pg_transport.rs` |
| Unit tests in `shared_metadata` | 99 | 102 |
| Tests in `pg_engine` (including `tests/`) | 734 | 740, 250 of them ignored without PostgreSQL |

To remeasure the reference count, run the current CLI guard against the
baseline's production sources. The expected guard failure lists one hit for
each matching term on a production line after stripping `#[cfg(test)]` items.
The same scanner and file exclusions produce the before and after counts.

```bash
baseline=$(mktemp -d "$PWD/target/pg-baseline.XXXXXX")
git archive 3911558b | tar -x -C "$baseline"
cp crates/studiofs/tests/architecture_vocabulary_test.rs "$baseline/crates/studiofs/tests/"
cargo test --manifest-path "$baseline/Cargo.toml" -p studiofs --test architecture_vocabulary_test \
  cli_production_code_has_no_postgres_driver_or_adapter_dependency \
  >"$baseline/cli-guard.log" 2>&1
awk -F: '/^crates\/studiofs\/src\/.*: found / { hits++; files[$1]++ }
  END { print hits, "hits in", length(files), "files" }' "$baseline/cli-guard.log"
```

Behavioral parity evidence for this change is recorded in
`.agent/execplans/sfs-1039-finish-pg-adapter-separation.md` (Outcomes): the
live PostgreSQL CLI, destroy, dump/load, snapshot, and Janitor suites pass. No
publication, replication, or schema SQL changed. The forward matrix
passed 8 of 8 cells on macOS (run `sfs1039-forward`, commit `3b0826dd`).
`check_publication_statements.py` on its Compose log measured 14 statements
per file-payload publication batch. The checker classified two batches under
the `0.2.4` SQL marker and one under the `0.2.5` SQL marker. These categories
identify SQL marker patterns. Binary provenance is recorded by the forward
matrix.

## 5. Remaining PostgreSQL-specific surface

These parts stay PostgreSQL-specific by design or wait for a backend that
needs them:

- The metadata dump format (`studiofs dump`/`load`) keeps the
  `metadata_state` column names. Dump version 6 records `source_backend` and
  validates `schema_revisions` against that backend's registry, so a new
  backend adds its registry and its `export_volume`/`restore_volume` mapping.
- `PgMetaEngine` is the replicated engine wrapper. Its replay, flush,
  checkpoint, and worker policies live in `shared_metadata`, but a new backend
  currently needs its own engine wrapper around `RedbMetaEngine` and the
  shared coordinator.
- The shared replication coordinator uses backend-neutral data types
  `PgSyncFailure`, `PgSyncLifecycle`, and `PgSyncPageDiagnostics` from
  `engine.rs`. Their existing names remain for compatibility. Neutral aliases
  live in `shared_metadata::diagnostics`.
- Operator text still says "PostgreSQL" in CLI help and messages. Changing it
  is a CLI surface change and is out of scope.
