# Validate local crash recovery on redb 5 (SFS-1141)

This ExecPlan follows `.agent/PLANS.md`. Keep Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective current as validation proceeds.

## Purpose / Big Picture

A StudioFS writer that crashes after acknowledging durable local data should be able to reopen the existing metadata and payload stores and read that data. An established client with a valid serving image should also retain its unpublished work while the remote services are unavailable. This plan records which redb 5 regressions establish those behaviors and which require a mounted acceptance run.

## Progress

- [x] (2026-11-30 15:50Z) Trace the local durability contract, repair rules, payload index, journal pruning and validation fixtures.
- [x] (2026-11-30 15:50Z) Add process-exit and failed-index-transaction regressions.
- [x] (2026-11-30 15:52Z) Complete focused non-mounted validation and record counts.
- [x] (2026-11-30 16:11Z) Record mounted acceptance and attach the scenario logs.

## Surprises & Discoveries

The existing metadata barrier test drops its writer before opening the file again. Since drop can perform clean-close bookkeeping, the new metadata test exits in a child process while the writer is still open. It observes a volatile rename after the explicit barrier and permits either complete transaction outcome on reopen.

The payload backend's injected index failure tests fail before the index transaction starts. A committed malformed row in the test fixture causes a later update in a real batch to fail after the first update has already touched rows, order indexes and accounting inside the transaction.

## Decision Log

- Decision on 2026-11-30 by Codex. Reuse the bounded test subprocess pattern from SFS-1140. An explicit process exit skips Rust destructors while giving the parent a deterministic status to check.
- Decision on 2026-11-30 by Codex. Use a long, test-only metadata worker interval in the barrier/volatile-tail subprocess. This keeps the idle worker from acknowledging the rename and makes the two guarantees observable in one run. Existing defaults and worker regressions exercise the production interval and deadline.
- Decision on 2026-11-30 by Codex. Open the existing Durable payload cache with Lightweight startup reconciliation in both child and parent. This uses the persisted payload index and the usual interrupted-mutation intent checks.

## Outcomes & Retrospective

The added tests target reproducible process exits and a mid-transaction malformed-record failure. The evidence covers completed physical redb compaction followed by reopen, an abandoned or failed local journal-prune transaction, and retry of interrupted payload removal. Mounted acceptance on macOS (macFUSE) verified offline crash/restart replay, exact publication after services returned, and interrupted maintenance takeover. An interruption during physical redb compaction, an interruption inside redb's own repair routine, power-loss recovery, Windows WinFSP (SFS-1144), and Linux FUSE (SFS-1145) remain outside this run's coverage.

## Context and Orientation

StudioFS stores the foreground serving graph, including names, inode attributes and references to cached payload bytes, in local redb metadata. The local event log records those changes for later replication. Its next sequence is the exclusive end of the log. Local pruning removes already acknowledged events and keeps a durable prune position and the namespace evidence used by later reconciliation.

The local payload store keeps bytes in files and tracks lifecycle, accounting and upload order in another redb database. Dirty entries are waiting for upload. Uploading entries represent uploads in progress at the time of exit and remain candidates for retry. Uploaded, evictable entries are eligible to be removed from the local cache. Cache eviction is distinct from object-store garbage collection, whose eligibility depends on the authoritative metadata graph.

The contract in `docs/juicefs-local-first-rust-contract.md` allows ordinary flush and last-handle release to acknowledge admission to volatile work. The production metadata idle interval is one second. Explicit `fsync` and clean shutdown drain admitted work and issue an Immediate redb transaction, which makes prior Durability::None metadata commits durable. Durable cache mode also syncs the local payload state required for recovery. Fast cache mode allows unsynced payload bytes to remain in the operating system page cache. Under `docs/adr/0013-fenced-local-graph-survives-unclean-shutdown.md`, a valid, fenced PostgreSQL-backed serving image can open and retain its local graph after an unclean exit. A legacy or already-repairing image can need PostgreSQL to reconstruct it.

Prior evidence is in `.agent/execplans/SFS-1137-redb-025-baseline.md`, `.agent/execplans/SFS-1140-redb-locking.md` and `docs/exec-plans/SFS-735-local-redb-event-log-pruning.md`.

## Plan of Work

In the non-mounted milestone, exercise immediate and relaxed metadata transactions through `crates/studiofs-meta/src/redb_engine/tests/recovery.rs`. Persist a file and its local chunk reference, apply an Immediate barrier, commit a volatile rename, then exit the child while its database is open. Reopen the same file and verify that the acknowledged graph survived and the recovered namespace and journal describe the same transaction history.

In `crates/studiofs-cache/src/runtime.rs`, exercise an unclean exit with both dirty and uploading payloads plus an eviction-eligible control. Verify the same cache root retains exact bytes, deterministic upload order, eligibility and accounting. In `crates/studiofs-cache/src/payload_index.rs`, make the second update in a batch encounter a malformed row and verify that the first update's changes disappear after reopen.

In the mounted milestone, run the registered crash-restart scenario. It must show that a writer can recover durable data from the same cache while authority services are unavailable, and then publish the surviving data after they return. Record the scenario invocation, host platform, build identity, and success or failure in Mounted evidence.

## Concrete Steps

Run the commands in Non-mounted evidence from the repository root. Test commands should report a positive pass count and zero failures. Capture each command's output under `target/sfs-1141/unit/`. Use the same fixture data on reruns. Clippy, formatting, and diff checks should exit successfully.

## Validation and Acceptance

1. After an abrupt process exit, the metadata transaction acknowledged by the explicit barrier and the Durable payload bytes survive. The volatile tail may disappear. If it survives, it agrees with the recovered journal and namespace.
2. Recovered dirty and uploading objects retain their bytes and order, appear once each in the replay list, and are excluded from cache eviction. The VFS deduplicates repeated references without dropping a live extent.
3. An injected malformed record or storage failure returns an error. The failed mutation leaves no partial namespace, chunk graph, index or accounting changes.
4. Recovery opens the existing stores and reconstructs the local serving view and pending work wherever the serving-state contract allows. Mounted acceptance exercises the native bridge with services unavailable and publication after reconnection.

## Non-mounted evidence

### Criterion a — the existing local durability boundary

`sfs1141_process_exit_recovers_metadata_barrier_and_consistent_volatile_tail` checks file and chunk recovery after the Immediate barrier, atomicity of the unacknowledged rename and monotonic allocation after reopen. `sync_local_metadata_executes_immediate_barrier`, `flush_metadata_only_executes_due_relaxed_barrier`, `default_engine_uses_one_second_volatile_metadata_durability`, `relaxed_durability_makes_idle_progress_without_another_write` and `relaxed_worker_keeps_the_original_barrier_deadline_after_a_wakeup` cover metadata worker and barrier behavior. `sfs312_write_is_visible_from_writer_state_before_local_durability_boundary`, `sfs312_fsync_persists_local_state_without_remote_visibility`, `winfsp_flush_is_volatile_until_fsync` and `deferred_namespace_written_file_commits_locally_without_explicit_flush` cover the VFS boundary and autonomous local work.

### Criterion b — unpublished payload replay

`sfs1141_process_exit_replays_dirty_and_uploading_payloads_from_existing_index` checks exact payload bytes, queue order and cardinality, byte counters and eviction candidates after abrupt exit. `reopening_restores_deterministic_dirty_upload_order`, `upsert_many_batches_accounting_and_lifecycle_updates` and `local_backend_index_transition_failure_survives_reopen_and_replay` cover accounting, lifecycle persistence and failed upload retry. `startup_replay_summary_reports_recovered_bytes_and_queued_uploads`, `startup_replay_restores_live_extents_for_duplicate_dirty_object_references` and `restart_replays_only_live_pending_extents` cover reconstruction and duplicate references through the VFS. `remove_regular_file_graph_marker_failure_rolls_back_and_retry_queues_every_object` covers metadata GC marker atomicity independently of local cache eviction.

### Criterion c — safe errors and rollback

`sfs1141_index_batch_rolls_back_rows_order_and_accounting_on_malformed_entry` verifies that the first index update is rolled back when the second fails. `namespace_create_rolls_back_when_event_sequence_overflows`, `replica_removal_error_aborts_prior_metadata_writes`, `table_removal_error_aborts_metadata_write_transaction` and `regular_file_overlay_batch_rolls_back_on_middle_failure` cover namespace and chunk rollback. `pruning_invalid_event_keeps_event_rows_and_floor_unchanged`, `local_event_pruning_drop_before_commit_preserves_rows_and_floor` and `redb_repair_does_not_partially_commit_when_lifecycle_rebuild_fails` cover interrupted maintenance. `sfs753_failed_index_put_clears_intent_after_payload_rollback`, `sfs753_failed_index_batch_clears_intent_after_payload_rollback`, `sync_local_metadata_propagates_barrier_failure_and_keeps_pending_state`, `volatile_flush_reports_a_previous_metadata_commit_failure` and `strict_metadata_barrier_surfaces_previous_volatile_overlay_error` cover injected failures and error propagation.

### Criterion d — local reopen and maintenance

`fenced_unclean_pg_image_keeps_local_graph_without_postgres_repair`, `pruned_acknowledged_prefix_reopens_with_unacknowledged_journal_suffix`, `local_event_pruning_floor_and_sequence_survive_reopen` and `pruned_local_dentry_mutation_survives_redb_reopen` cover serving graph and journal retention. `sfs1140_interrupted_writer_requires_repair_from_a_writable_open` and `sfs1140_writable_open_initializes_a_zero_byte_file_left_by_an_interrupted_create` cover repair admission and interrupted initial creation. `test_recover_undo_logs_replays_deferred_from_replaying_phase` and `test_recover_undo_logs_replays_pending_from_replaying_phase` cover locally resumable undo. `baseline_caches_round_trip_through_redb_5_compaction` and `baseline_payload_index_fixture_round_trips_through_redb_5_compaction` cover reopening after completed compaction. `sfs753_single_put_crash_recovery_is_lightweight_and_repeatable` and `sfs754_live_removal_retry_and_reindexed_payload_survive_intent_replay` cover interrupted put/removal intent recovery. `contract_core_harness_runs_ops_and_reopens_with_invariants`, `contract_vfs_harness_reopens_fixture_and_runs_core_invariants`, `offline_s3_does_not_break_local_read_after_write` and `flush_with_offline_s3_keeps_data_locally_committed_and_queued` cover ordinary local reopen and offline operations.

### Command results

Executed on macOS arm64. The test logs use the package and filter in the filename, with `:` replaced by `_`. The table reports the successful reruns after the cache test assertions were adjusted to work with types that omit `Debug`.

| Command | Passed | Failed |
| --- | ---: | ---: |
| `cargo test -p studiofs-meta --lib baseline_caches_round_trip_through_redb_5_compaction` | 1 | 0 |
| `cargo test -p studiofs-meta --lib contract_core_harness` | 9 | 0 |
| `cargo test -p studiofs-meta --lib default_engine_uses_one_second_volatile_metadata_durability` | 1 | 0 |
| `cargo test -p studiofs-meta --lib fenced_unclean_pg_image_keeps_local_graph_without_postgres_repair` | 1 | 0 |
| `cargo test -p studiofs-meta --lib local_event_pruning` | 17 | 0 |
| `cargo test -p studiofs-meta --lib local_storage_compaction` | 5 | 0 |
| `cargo test -p studiofs-meta --lib pruned_acknowledged_prefix_reopens_with_unacknowledged_journal_suffix` | 1 | 0 |
| `cargo test -p studiofs-meta --lib pruned_local_dentry_mutation_survives_redb_reopen` | 1 | 0 |
| `cargo test -p studiofs-meta --lib pruning_invalid_event_keeps_event_rows_and_floor_unchanged` | 1 | 0 |
| `cargo test -p studiofs-meta --lib recover_undo_logs` | 7 | 0 |
| `cargo test -p studiofs-meta --lib redb_engine::tests::txn::` | 19 | 0 |
| `cargo test -p studiofs-meta --lib redb_repair_does_not_partially_commit_when_lifecycle_rebuild_fails` | 1 | 0 |
| `cargo test -p studiofs-meta --lib regular_file_overlay_batch` | 3 | 0 |
| `cargo test -p studiofs-meta --lib relaxed_` | 6 | 0 |
| `cargo test -p studiofs-meta --lib sfs1140_` | 6 | 0 |
| `cargo test -p studiofs-meta --lib sfs1141_` | 1 | 0 |
| `cargo test -p studiofs-meta --lib sync_local_metadata_` | 2 | 0 |
| `cargo test -p studiofs-cache --lib baseline_payload_index_fixture_round_trips_through_redb_5_compaction` | 1 | 0 |
| `cargo test -p studiofs-cache --lib local_backend_index_transition_failure_survives_reopen_and_replay` | 1 | 0 |
| `cargo test -p studiofs-cache --lib reopening_restores_deterministic_dirty_upload_order` | 1 | 0 |
| `cargo test -p studiofs-cache --lib sfs1141_` | 2 | 0 |
| `cargo test -p studiofs-cache --lib sfs753_failed_index_` | 2 | 0 |
| `cargo test -p studiofs-cache --lib sfs753_single_put_crash_recovery_is_lightweight_and_repeatable` | 1 | 0 |
| `cargo test -p studiofs-cache --lib sfs754_failed_index_removal` | 1 | 0 |
| `cargo test -p studiofs-cache --lib sfs754_live_removal_retry_and_reindexed_payload_survive_intent_replay` | 1 | 0 |
| `cargo test -p studiofs-cache --lib upsert_many_batches_accounting_and_lifecycle_updates` | 1 | 0 |
| `cargo test -p studiofs-vfs --lib contract_vfs_harness` | 3 | 0 |
| `cargo test -p studiofs-vfs --lib deferred_namespace_written_file_commits_locally_without_explicit_flush` | 1 | 0 |
| `cargo test -p studiofs-vfs --test vfs_test flush_with_offline_s3_keeps_data_locally_committed_and_queued` | 1 | 0 |
| `cargo test -p studiofs-vfs --test vfs_test offline_s3_does_not_break_local_read_after_write` | 1 | 0 |
| `cargo test -p studiofs-vfs --test vfs_test restart_replays_only_live_pending_extents` | 1 | 0 |
| `cargo test -p studiofs-vfs --lib sfs312_` | 4 | 0 |
| `cargo test -p studiofs-vfs --lib shutdown_reclaims_displaced_` | 2 | 0 |
| `cargo test -p studiofs-vfs --lib startup_replay_restores_live_extents_for_duplicate_dirty_object_references` | 1 | 0 |
| `cargo test -p studiofs-vfs --lib startup_replay_summary_reports_recovered_bytes_and_queued_uploads` | 1 | 0 |
| `cargo test -p studiofs-vfs --lib strict_metadata_barrier_surfaces_previous_volatile_overlay_error` | 1 | 0 |
| `cargo test -p studiofs-vfs --lib volatile_flush_reports_a_previous_metadata_commit_failure` | 1 | 0 |
| `cargo test -p studiofs-vfs --lib winfsp_flush_is_volatile_until_fsync` | 1 | 0 |

The commands report 111 passes across the three crates, with 82 in metadata, 11 in cache and 18 in VFS.

Each of these checks exited successfully. Logs are in `target/sfs-1141/unit/`.

    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo clippy -p studiofs-cache --all-targets -- -D warnings
    cargo clippy -p studiofs-vfs --all-targets -- -D warnings
    cargo fmt -p studiofs-meta -p studiofs-cache -- --check
    git diff --check

## Mounted evidence

Host: macOS 27.2 arm64, macFUSE 5.5.0, Docker 29.8.2 (OrbStack), compose images `postgres:18-alpine`, `rustfs/rustfs:latest`, `toxiproxy:2.12.0`. Binaries were rebuilt from the final working tree on this branch (base `8d1edca1`) before each counted run:

```sh
cargo build --locked -p studiofs -p studiofs-e2e
export STUDIOFS_E2E_MOUNT_ROOT="$(mktemp -d /private/tmp/studiofs-sfs1141-mounts.XXXXXX)"
STUDIOFS_MOUNT_BACKEND=macfuse target/debug/studiofs-e2e run mounted-client-crash-restart-recovery \
  --studiofs-bin target/debug/studiofs --platform macos-fuse --infra compose \
  --root target/sfs-1141/mounted --run-id sfs1141-crash-restart-r2 --retain always
STUDIOFS_MOUNT_BACKEND=macfuse target/debug/studiofs-e2e run snapshot-materializer-takeover \
  --studiofs-bin target/debug/studiofs --platform macos-fuse --infra compose \
  --root target/sfs-1141/mounted --run-id sfs1141-maintenance --retain always
```

`mounted-client-crash-restart-recovery` (run `sfs1141-crash-restart-r2`, after the review fixes): passed, 0 skipped.

- Before remote publication (PostgreSQL and RustFS stopped, write + rename + `fsync` of a 4,194,358-byte, two-block file, force kill, offline remount). Runtime snapshots: before outage pending 0/0 B, journal generation 2; before kill pending 2 objects / 4,194,358 B, generation 12; after offline remount pending 2 / 4,194,358 B, generation 12, startup replay failures 0, quarantined inodes 0, orphan dirty payloads removed 0; the peer and the staging name were not visible. After services returned: pending 0, completed exactly 2 / 4,194,358 B, generation 17, sync state `safe`, writer and peer SHA-256 equal to the intended payload, trees converged with no differences.
- After the local durability boundary (`fsync`, force kill, remount): writer and peer read the intended SHA-256. The closed-without-`fsync` probe is observation-only; in this run it recovered the intended bytes (no stronger guarantee is claimed).

`snapshot-materializer-takeover` (run `sfs1141-maintenance`, restart after an interrupted maintenance owner): passed in 94 s, 0 skipped.

Reports: `target/sfs-1141/mounted/<run-id>/report.json`, with runtime snapshots under `artifacts/scenarios/mounted-client-crash-restart-recovery/validation-*`.

Environment-gated: the Windows write-through branch of the workload is not compiled or run here (no MinGW/MSVC cross toolchain; covered by SFS-1144). Linux FUSE is covered by SFS-1145. Crashes inside redb's physical compaction/repair and power loss are not exercised.

## Idempotence and Recovery

Each regression creates a new temporary directory under the Cargo target directory and only writes its own local fixtures. The process helper bounds child execution and reaps a child on timeout. Rerun the same command to get a fresh database and cache; keep the original command output if diagnosing a failure.

## Artifacts and Notes

The focused logs are in `target/sfs-1141/unit/`. The child exit status distinguishes the intended interruption from a panic, test selection failure or timeout. No product code changes were needed for the non-mounted regressions.

## Interfaces and Dependencies

The tests use existing `RedbMetaEngine`, `LocalPayloadBackendRuntime`, `CacheIndex` and `studiofs_test_support::output_within` APIs. The non-mounted fixtures need neither a PostgreSQL service nor a provisioned S3 bucket. The offline VFS integrations simulate an unreachable S3 endpoint on loopback.
