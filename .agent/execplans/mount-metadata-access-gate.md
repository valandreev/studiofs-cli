# Require controller access for shared mounts

## Purpose and Intent

An administrator can revoke a user's metadata access. Every new shared mount must prove account access to its volume. Running mounts tolerate a network outage and detach gracefully on an explicit denial, preserving local work.

## Progress

- [x] 2026-12-13 16:40 UTC. Traced native attach, deferred engine open, shared transport errors, replication and shutdown.
- [x] 2026-12-13 16:55 UTC. Implement and test admission, denial classification and graceful shutdown.
- [x] 2026-12-13 16:59 UTC. Update contracts and validate the affected packages.

## Surprises & Discoveries

The native Windows ready callback used to precede registration of the shutdown sender. Registration now comes first. Redis snapshot ports retain an adapter but need their source engine held for the lifetime of the access checks. Pooled connections can outlive account changes. The shared engine has an existing 15-second session heartbeat.

## Decision Log

2026-12-13. Use the volume UUID read for admission, and a fresh connection on the poll worker's heartbeat for account changes hidden by pooling. Preserve deferred replay and the offline engine API for administrative opens. Reuse native shutdown and local journal replay. No persistent data changes.

## Outcomes & Retrospective

All 43 focused tests passed. A PostgreSQL wire error fixture and a Redis test server exercise denial handling. The runtime test reopens redb and checks the pending inode and journal counters after shutdown. Three crash scenarios now bring the controller back before remount while S3 remains down. No service configuration was available for live PostgreSQL or Valkey tests. Native attachment, revocation, subsequent payload publication and peer convergence still need live validation. Linux and macOS were inspected only.

## Context and Orientation

The CLI in `crates/studiofs/src/cli/mount/session.rs` prepares a single foreground runtime for all bridges. The shared engine in `crates/studiofs-meta/src/pg_engine.rs` serves local redb and owns background workers for both controllers. A denial is an explicit authentication or authorization error, distinct from transport and protocol errors.

## Plan of Work

Carry denial through the PostgreSQL and Redis classifiers and shared port conversions. Gate mount opens before starting workers. Route worker errors into a one-shot shutdown request armed when the bridge attaches. Keep normal shutdown ownership and update the mount guide.

## Concrete Steps

From the repository root run `cargo test -p studiofs-meta --features redis --lib mount_access` and `cargo test -p studiofs mount_meta_session`. Check the changed crates with Cargo check and Clippy, then run `cargo fmt --check` and `git diff --check`.

## Validation and Acceptance

Require nonzero passing tests. A refused connection blocks startup, a local volume opens, and only explicit denial requests graceful shutdown. For live validation use a disposable account and volume, disconnect the controller, restore it and revoke access. Verify detachment and subsequent replay with restored credentials.

## Idempotence and Recovery

Focused tests use temporary roots. Restore access and reopen with the original metadata and payload directories. Never remove pending journal or payload data.

## Artifacts and Notes

The initial checkout on `t3/mount-metadata-access-gate` was clean at `b1ec449d3`. Cargo used the configured external target directory on Windows. The focused checks below cover the final code unless marked otherwise.

- `cargo test -p studiofs mount_meta_session_refuses_unreachable_controller` — RED before the fix. The single regression failed because the local image opened without contacting the controller.
- `cargo run -p studiofs-e2e -- list` — Passed before changes to the scenario runner.
- `cargo test -p studiofs-meta --features redis --lib -- mount_access noop_reply_counts_only_with_successful_anchor_write startup_schema_unreachable_postgres_falls_back_to_local_first startup_schema_connect_timeout_falls_back_to_local_first prepare_for_close_cancels_poll_metadata_sync` — 10 passed.
- `cargo test -p studiofs --bin studiofs -- mount_meta_session mount_access_daemon foreground_shutdown_releases_vfs_handles_before_runtime_shutdown wait_for_daemon_mount_record_rejects_failed_child_state snapshot_mount_runtime` — 10 passed.
- `cargo test -p studiofs-winfsp --lib -- graceful_shutdown shutdown_registration` — 5 passed.
- `cargo test -p studiofs-e2e --lib -- crash_restart mixed_report_requires_real_identities_and_each_operation` — 18 passed. These are runner unit tests.
- `cargo check -p studiofs-meta -p studiofs-winfsp -p studiofs -p studiofs-e2e` — Passed.
- `cargo clippy -p studiofs-meta -p studiofs-winfsp -p studiofs -p studiofs-e2e --all-targets -- -D warnings` — Passed.
- `cargo fmt -p studiofs-meta -p studiofs-winfsp -p studiofs -p studiofs-e2e` — Passed.
- `cargo fmt --check -p studiofs-meta -p studiofs-winfsp -p studiofs -p studiofs-e2e` — Passed.
- `git diff --check` — Passed.

### Files changed

- `.agent/execplans/mount-metadata-access-gate.md`
- `crates/studiofs-e2e/src/scenario/workloads/forward_compat_matrix/mixed_release.rs`
- `crates/studiofs-e2e/src/scenario/workloads/recoverable_trash_durability.rs`
- `crates/studiofs-e2e/src/scenario/workloads/smoke_outage.rs`
- `crates/studiofs-e2e/src/scenario/workloads/tests/crash_restart.rs`
- `crates/studiofs-meta/src/engine.rs`
- `crates/studiofs-meta/src/lib.rs`
- `crates/studiofs-meta/src/mount_access.rs`
- `crates/studiofs-meta/src/pg_engine.rs`
- `crates/studiofs-meta/src/pg_engine/lifecycle.rs`
- `crates/studiofs-meta/src/pg_engine/metadata_notify.rs`
- `crates/studiofs-meta/src/pg_engine/runtime.rs`
- `crates/studiofs-meta/src/pg_engine/shared_adapter.rs`
- `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs`
- `crates/studiofs-meta/src/pg_engine/tests/mod.rs`
- `crates/studiofs-meta/src/pg_transport.rs`
- `crates/studiofs-meta/src/redis_engine/binding.rs`
- `crates/studiofs-meta/src/redis_engine/transport.rs`
- `crates/studiofs-meta/src/redis_transport/connect.rs`
- `crates/studiofs-meta/src/redis_transport/mod.rs`
- `crates/studiofs-meta/src/redis_transport/probe.rs`
- `crates/studiofs-meta/src/shared_metadata/coordination/notifications.rs`
- `crates/studiofs-meta/src/shared_metadata/error.rs`
- `crates/studiofs-winfsp/src/lib.rs`
- `crates/studiofs/src/cli/mount/backend.rs`
- `crates/studiofs/src/cli/mount/mod.rs`
- `crates/studiofs/src/cli/mount/session.rs`
- `docs/adr/0013-fenced-local-graph-survives-unclean-shutdown.md`
- `docs/architecture.md`
- `docs/juicefs-local-first-rust-contract.md`
- `docs/local-first-validation-matrix.md`
- `docs/metadata.md`
- `docs/pg-sync-contract.md`
- `docs/tests.md`
- `docs/user-guide/en/14-mount-your-volume-studiofs-mount.md`
- `docs/user-guide/uk/14-mount-your-volume-studiofs-mount.md`

## Interfaces and Dependencies

Use `SharedBackendHandle::fetch_remote_uuid`, the shared engine runtime, and the existing CLI bridge shutdown mechanisms. Keep denial callbacks free of engine references.

Revision of 2026-12-13. Recorded the original admission and shutdown plan, then updated it with the bridge ordering, snapshot ownership, recovery scenario changes and final validation evidence.
