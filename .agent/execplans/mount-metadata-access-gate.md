# Require controller access for shared mounts

## Purpose and Intent

An administrator can revoke a user's metadata access. Every new shared mount must prove account access to its volume. Running mounts tolerate outages and partial command denials. They detach gracefully only when a fresh access check confirms rejected authentication or denied access to the volume UUID, preserving local work.

## Progress

- [x] 2026-12-13 16:40 UTC. Traced native attach, deferred engine open, shared transport errors, replication and shutdown.
- [x] 2026-12-13 16:55 UTC. Implement and test admission, denial classification and graceful shutdown.
- [x] 2026-12-13 16:59 UTC. Update contracts and validate the affected packages.

- [x] 2026-12-13. SFS-1221 review follow-up. Reproduced the Redis retry and both daemon record failures. Bounded the heartbeat to one fresh connection, preserved typed startup refusals and added regression tests.

- [x] 2026-12-13. Reproduced partial permission failures, restricted revocation to the heartbeat access check, and verified channel retry and local persistence.

## Surprises & Discoveries

2026-12-13. The generic async bridge, publication failure recorder and notification listener each treated a partial permission denial as mount revocation. All four focused regressions failed on the original implementation, including a real listener retry against a fake Redis server.

The native Windows ready callback used to precede registration of the shutdown sender. Registration now comes first. Redis snapshot ports retain an adapter but need their source engine held for the lifetime of the access checks. Pooled connections can outlive account changes. The shared engine has an existing 15-second session heartbeat.

## Decision Log

2026-12-13. Use the volume UUID read for admission, and a fresh connection on the poll worker's heartbeat for account changes hidden by pooling. Preserve deferred replay and the offline engine API for administrative opens. Reuse native shutdown and local journal replay. No persistent data changes.

2026-12-13. The worker now gives connection setup and the volume read one shared connect-timeout budget inside the existing cancellation scope. PostgreSQL uses the active pool's URL. Redis opens one unpooled connection using the existing TLS setup, bypassing retries and server admission for this read only. Cold admission and write policy remain unchanged. Only an explicit denial trips the mount latch.

The daemon reports a typed startup refusal while the native bridge is still starting. After attachment any exit clears the record during cleanup. The native readiness callback determines the phase.

2026-12-13. Limit the shutdown request to an explicit rejection during the existing 15-second heartbeat check. Connection setup distinguishes authentication from a command privilege error before the UUID read. Retry notification subscriptions independently and retain the existing fallback poll and publication error handling.

## Outcomes & Retrospective

The original implementation passed 43 focused tests. A PostgreSQL wire error fixture and a Redis test server exercise denial handling. The runtime test reopens redb and checks the pending inode and journal counters after shutdown. Three crash scenarios now bring the controller back before remount while S3 remains down. No service configuration was available for live PostgreSQL or Valkey tests. Native attachment, revocation, subsequent payload publication and peer convergence still need live validation. Linux and macOS were inspected only.

## Context and Orientation

The CLI in `crates/studiofs/src/cli/mount/session.rs` prepares a single foreground runtime for all bridges. The shared engine in `crates/studiofs-meta/src/pg_engine.rs` serves local redb and owns background workers for both controllers. A denial is an explicit authentication or authorization error, distinct from transport and protocol errors.

## Plan of Work

Carry denial through the PostgreSQL and Redis classifiers and shared port conversions. Gate mount opens before starting workers. Route confirmed recheck denials into a one-shot shutdown request armed when the bridge attaches. Keep normal shutdown ownership and update the mount guide.

## Concrete Steps

From the repository root run `cargo test -p studiofs-meta --features redis --lib mount_access` and `cargo test -p studiofs mount_meta_session`. Check the changed crates with Cargo check and Clippy, then run `cargo fmt --check` and `git diff --check`.

## Validation and Acceptance

Require nonzero passing tests. A refused connection blocks startup, a local volume opens, and only rejected authentication or a denied volume UUID read during the heartbeat requests graceful shutdown. For live validation use a disposable account and volume, disconnect the controller, restore it and revoke access. Verify detachment and subsequent replay with restored credentials.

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

### SFS-1221 review validation

- `cargo test -p studiofs-meta --features redis --lib mount_access` — RED with 7 passing and 1 failing. The fake server counted four connections instead of two after admission and a dropped recheck. GREEN with 8 passing after the fix, covering both AUTH rejection and volume ACL rejection.
- `cargo test -p studiofs --bin studiofs mount_access_daemon` — RED with 2 failures. The parent saw the generic failure and the post-attach PID file remained.
- `cargo test -p studiofs --bin studiofs -- mount_access_daemon mount_record_state_maps failed_mount_record_is_retained prepared_mount_launch_failure_removes_foreground_record prepared_mount_launch_success_invokes_backend_and_removes_pid_file sfs1206_mount_record_publication wait_for_daemon_mount_record_rejects_failed_child_state` — 8 passed. The tests exercise an on-disk daemon record and an attached fake bridge returning an error. They do not start a native mount or a separate daemon process.
- `cargo test -p studiofs-meta --features redis --lib -- mount_access prepare_for_close_cancels_poll_metadata_sync prepare_for_close_cancels_inflight_remote_step eviction_policy_change_revokes_read_write probe_facts_reports_a_refused_server_without_admitting_it` — 12 passed, including cancellation of in-flight poll work and the unchanged Redis server admission policy.
- `cargo check -p studiofs-meta --no-default-features --features redis --tests` — passed.
- `cargo check -p studiofs-meta -p studiofs --features studiofs-meta/redis` — passed.
- `cargo clippy -p studiofs-meta -p studiofs --features studiofs-meta/redis --all-targets -- -D warnings` — passed.
- `cargo fmt -p studiofs-meta -p studiofs`, `cargo fmt --check -p studiofs-meta -p studiofs` and `git diff --check` — passed.

### SFS-1221 partial permission regression validation

Started this follow-up at `a0e9e31ab` on Windows. The following checks used the existing worktree and configured Cargo target directory.

- `cargo test -p studiofs-meta --features redis --lib mount_access` ran 10 tests before the fix. Six passed and four failed. The scripted subscription signalled denial once, the command requested shutdown, the publication failure revoked access, and the Redis listener revoked access despite a successful UUID recheck. All 10 passed after moving revocation to the heartbeat check. The final run passed 12 tests including the two setup cases below.
- `cargo test -p studiofs-meta --features redis --lib connect_requires_authentication_rejection` failed both tests with the original mappings. PostgreSQL `42501` and Redis `NOPERM` were treated as authentication failures before the UUID read. Both passed after distinguishing setup from the read.
- PR review correction: PostgreSQL reports a lost `CONNECT` privilege on the target database as `42501` during startup (`postinit.c`), before any volume query. Startup `42501` is therefore an explicit denial again and makes the heartbeat recheck unmount. Because only `recheck_mount_access` and the cold gate act on the denial, the classification does not make other SQL failures unmount. Redis setup `NOPERM` stays non-final because the recheck's UUID read decides access. `mount_access_postgres_connect_rejection_is_denial` covers 28P01, 28000 and 42501 as denials, and 53300, 57P03 and 3D000 as non-denials.
- `cargo test -p studiofs-meta --features redis --lib -- prepare_for_close_cancels_poll_metadata_sync prepare_for_close_cancels_inflight_remote_step eviction_policy_change_revokes_read_write probe_facts_reports_a_refused_server_without_admitting_it` passed 4 tests.
- `cargo fmt -p studiofs-meta` passed.
- `cargo fmt --check -p studiofs-meta` passed.
- `cargo check -p studiofs-meta --features redis` passed.
- `cargo check -p studiofs-meta --no-default-features --features redis --tests` passed.
- `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` passed.
- `cargo clippy -p studiofs-meta --no-default-features --features redis --all-targets -- -D warnings` passed.
- `git diff --check` passed.

The Redis regression waits for a second SUBSCRIBE, verifies the listener reconnect count and a successful UUID read, then simulates WRONGPASS. The dedicated connection test also covers NOAUTH, NOPERM on HGET, and a dropped connection. PostgreSQL uses wire error fixtures. This follow-up did not run live services or a native mount.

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
- `crates/studiofs-meta/src/pg_engine/shared_backend.rs`
- `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs`
- `crates/studiofs-meta/src/pg_engine/tests/mod.rs`
- `crates/studiofs-meta/src/pg_transport.rs`
- `crates/studiofs-meta/src/redis_engine/binding.rs`
- `crates/studiofs-meta/src/redis_engine/shared_adapter.rs`
- `crates/studiofs-meta/src/redis_engine/transport.rs`
- `crates/studiofs-meta/src/redis_transport/connect.rs`
- `crates/studiofs-meta/src/redis_transport/mod.rs`
- `crates/studiofs-meta/src/redis_transport/probe.rs`
- `crates/studiofs-meta/src/shared_metadata/coordination/notifications.rs`
- `crates/studiofs-meta/src/shared_metadata/error.rs`
- `crates/studiofs-meta/src/shared_metadata/tests.rs`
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

Revision of 2026-12-13. Recorded the original admission and shutdown plan, then updated it with the bridge ordering, snapshot ownership, recovery scenario changes and final validation evidence. Added the SFS-1221 review regressions, heartbeat budget and daemon record lifecycle after reproducing the reported failures. Recorded the partial permission fix and its regression evidence.
