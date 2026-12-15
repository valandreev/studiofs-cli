# PostgreSQL Baseline Characterization Gate

This document defines the executable PostgreSQL baseline gate established before
the backend-neutral metadata refactor. It maps every required behavioral
category to its live-PostgreSQL ignored tests, documents the characterization
tests added to close coverage gaps, explains how to run the reproducible
containerized runners, and records baseline measurements.

No production behavior or persisted metadata format was changed to establish
this gate.

## Category Coverage Map

All PostgreSQL-only tests below are executed by the baseline runners using
isolated per-test schemas (`IsolatedPgSchema` / `PgTestSchema`) against a
disposable `postgres:18-alpine` container. Combined PostgreSQL + S3 tests are
listed separately as environment-gated and are not run by the PG-only baseline
runner. The CI S3/PostgreSQL gate (`.github/workflows/linux.yml`) runs only a
selected subset of them; the rest remain manual.

| Category | Test Name(s) / Filter | File |
| --- | --- | --- |
| **Runtime reachability** | `pg_test_database_is_reachable_for_ci_gate` (`pg_engine::tests::runtime::`, 1 test) | `crates/studiofs-meta/src/pg_engine/tests/runtime.rs` |
| **Publish / replay** | `pg_engine::tests::remote_apply::` (45 tests: concurrent creates/renames/unlinks, atomic publish switch, overlay conflict isolation, hardlinks, symlinks, xattr overlay, reopen recovery after crash/gap) | `crates/studiofs-meta/src/pg_engine/tests/remote_apply.rs` |
| **Publish / replay (paging & batching)** | `pg_engine::tests::metadata_paging::` (10 tests: cursor/target/batch budget, byte budget, oversized atomic first batch, pruned replay gap, mixed client identity rejection, decode error row identification, unsupported event fence, producer batch split & single-event byte cap) | `crates/studiofs-meta/src/pg_engine/tests/metadata_paging.rs` |
| **Publish / replay (backlog & repair)** | `pg_engine::tests::replication_backlog::` (8 tests: out-of-order file publications, oversized event gap survival, hidden flush tail republish, redb repair catch-up & deadline degradation) | `crates/studiofs-meta/src/pg_engine/tests/replication_backlog.rs` |
| **Publish / replay (checkpoints & catch-up)** | `pg_engine::tests::lifecycle::` (checkpoint publication, lease takeover, freshness tracking, frozen startup catch-up target, stale rebootstrap with/without pending overlay, command pool reuse/discard) | `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs` |
| **Startup / degraded mode** | `isolated_pg_volumes_use_schema_specific_id_ranges`, `startup_schema_command_timeout_falls_back_to_local_first`, `startup_schema_distinguishes_additive_optional_absent_and_incompatible_schemas`, `startup_schema_refuses_damaged_event_publication_fence_until_repair` (`pg_engine::tests::startup_schema::`, 4 tests); `stale_local_open_does_not_replay_remote_event_tail`, `fresh_client_empty_volume_reaches_live_at_zero_target` | `crates/studiofs-meta/src/pg_engine/tests/startup_schema.rs`, `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs` |
| **Startup / degraded mode (new)** | `pg_startup_degraded_mode_serves_local_writes_and_recovers_on_reopen` (opens against unreachable PG, verifies disconnected status + local read/write + reachability error on flush, then recovers and replicates on reopen) | `crates/studiofs-meta/src/pg_engine/tests/baseline_chaos.rs` |
| **Notify / poll fallback** | `test_pg_sync_metadata_between_clients`, `test_pg_metadata_notify_listener_wakes_remote_sync_without_poll`, `test_pg_metadata_notify_listener_start_syncs_missed_change`, `test_pg_metadata_notify_listener_releases_engine_after_drop`; **new:** `test_pg_metadata_notify_reconnects_after_backend_termination_and_catches_up`, `test_pg_fallback_poll_discovers_remote_change_without_notify` (`pg_engine::tests::metadata_notify::`, 6 tests) | `crates/studiofs-meta/src/pg_engine/tests/metadata_notify.rs` |
| **Locks (leases & workers)** | `pg_engine::tests::lock_leases::` (8 tests: identity mismatch rejection, exclusive peer blocking, concurrent first-acquire serialization, missing table refusal, lease expiry, renewal, notify refresh); `pg_engine::tests::lock_workers::` (2 tests: lazy notify/renew worker startup, drop release) | `crates/studiofs-meta/src/pg_engine/tests/lock_leases.rs`, `crates/studiofs-meta/src/pg_engine/tests/lock_workers.rs` |
| **Locks (advisory / janitor)** | `test_pg_janitor_lock_is_exclusive`, `janitor_read_only_session_validates_binding_and_lock`, `snapshot_creation_waits_for_the_standalone_janitor_lock`, `concurrent_snapshot_creations_released_by_the_janitor_do_not_deadlock` (`pg_engine::tests::janitor::`, 11 tests total); `pg_event_log_prune_defers_when_its_lock_is_contended` | `crates/studiofs-meta/src/pg_engine/tests/janitor.rs`, `crates/studiofs-meta/src/pg_engine/tests/event_log_pruning.rs` |
| **Snapshot maintenance (control / policy / reachability / replay / pruning)** | `pg_engine::tests::snapshot_control::` (10 tests: capture tx, delete CAS, ready-relative expiry, mount renewal fencing, retention limit, collision suffixes, redaction); `pg_engine::tests::snapshot_policy::` (6 tests: generation CAS, atomic slot claim + job insert, fenced job claim/renew/release, payload proofs); `pg_engine::tests::snapshot_reachability::` (15 tests: deleted-object rejection, deletion claim fences, payload watermarks, reference ledger backfill/batching, abandoned upload retirement); `pg_engine::tests::snapshot_replay::` (3 tests: exact cut reconstruction, checkpoint byte retention, bounded growth); `pg_engine::tests::event_log_pruning::` (4 tests: bounded batch delete, lock contention deferral, snapshot source retention) | `crates/studiofs-meta/src/pg_engine/tests/snapshot_control.rs`, `snapshot_policy.rs`, `snapshot_reachability.rs`, `snapshot_replay.rs`, `event_log_pruning.rs` |
| **Failure injection / chaos** | `startup_catch_up_fault_before_page_fetch_reopens_from_original_cursor`, `startup_catch_up_fault_after_later_page_fetch_reopens_from_last_committed_page`, `startup_catch_up_fault_before_local_commit_reopens_without_partial_page`, `startup_catch_up_fault_after_local_commit_reopens_from_committed_page`, `stale_client_rebootstrap_failure_preserves_old_base_until_valid_checkpoint_is_available`, `pg_checkpoint_lease_takeover_advances_fence_and_rejects_old_owner`, `pg_maintenance_stale_claim_is_rejected`, `client_session_leases_failed_heartbeat_preserves_local_reads_and_recovers`; **new:** `pg_startup_degraded_mode_serves_local_writes_and_recovers_on_reopen`, `pg_connection_loss_recovers_pooled_publish_and_sync`, `pg_aborted_publish_transaction_preserves_cursor_and_retries_cleanly` (`pg_engine::tests::baseline_chaos::`, 3 tests) | `crates/studiofs-meta/src/pg_engine/tests/baseline_chaos.rs`, `lifecycle.rs`, `client_session_leases.rs`, `volume_protocol.rs` |
| **Recoverable trash** | `test_pg_retained_*` and `retained_*` in `pg_engine::tests::lifecycle::` (26 tests: publication response-loss retry, authority receipt enforcement, purge settlement to GC queue, expiry vs offline restore conflicts, ABA period protection, competing restores, orphan finalize deferral, losing child purge preservation); `load_seeds_trash_authority_and_rejects_existing_trash_rows` | `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs`, `crates/studiofs/src/cli/dump_load.rs` |
| **Volume settings** | `test_pg_volume_settings_authoritative_cas_converges_two_clients`, `test_pg_compression_policy_cas_checkpoint_and_replication`, `test_pg_umeta_updates_requested_fields_atomically_and_refreshes_existing_cache` | `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs` |
| **Allocator watermarks** | `id_reservation_pg_allocator_two_fresh_roots_receive_four_unique_namespaces`, `id_reservation_pg_allocator_retired_inode_counter_is_removed_during_bootstrap`, `id_reservation_pg_allocator_untrustworthy_state_mints_fresh_pair_online`, `id_reservation_pg_allocator_invalid_namespace_does_not_commit`, **new:** `id_reservation_pg_allocator_watermarks_persist_monotonically_across_reopen` (`pg_engine::tests::inode_allocator::`, 5 tests); `pruned_deletion_fences_stay_fenced_below_the_payload_watermark`, `reported_payload_watermark_bounds_cli_janitor_fences` | `crates/studiofs-meta/src/pg_engine/tests/inode_allocator.rs`, `snapshot_reachability.rs` |
| **Compatibility fences** | `pg_engine::tests::client_session_leases::` (11 tests: expired generation fencing, policy epoch & role capabilities, format 5 adoption, per-volume event publication fence); `pg_engine::tests::volume_protocol::` (10 tests: write requirement, policy epoch recheck, mount policy freeze, cutover dry-run/activate races, contract DDL retirement); `pg_engine::tests::migrations::` (1 test: migration registry apply/resume/drift refusal); `test_format6_upgrade_fences_old_publication_and_deletion_claims`, `test_pg_checkpoint_refuses_to_promote_legacy_format`, `test_pg_event_publication_refuses_legacy_format` | `crates/studiofs-meta/src/pg_engine/tests/client_session_leases.rs`, `volume_protocol.rs`, `migrations.rs`, `lifecycle.rs` |
| **CLI PG-only dump/load & init** | `cli::dump_load::tests::` (8 tests: format6 adoption refusal, round-trip restore, unpublished checkpoint refusal, unsupported replay refusal, rollback on failed load, pruned-tail snapshot preservation, trash authority seeding); `cli::init::tests::init_repairs_existing_schema_before_volume_guard` (1 test) | `crates/studiofs/src/cli/dump_load.rs`, `crates/studiofs/src/cli/init.rs` |
| **Representative PG benchmarks** | `pg_engine::tests::baseline_benchmark::pg_baseline_publish_replay_and_checkpoint_timing` (publish throughput, peer replay latency, checkpoint publish & bootstrap read latency) and `pg_engine::tests::checkpoint_scalability::checkpoint_scalability` (run with `SFS720_NAMESPACE_SIZES=1000,10000`, `SFS720_SAMPLES=2`) | `crates/studiofs-meta/src/pg_engine/tests/baseline_benchmark.rs`, `checkpoint_scalability.rs` |

### Environment-Gated Combined PostgreSQL + S3 Tests (Outside PG-Only Runner)

The following live-PG tests also require a configured S3/RustFS endpoint
(`STUDIOFS_S3_*`) or mounted FUSE/WinFSP driver and are therefore not executed
by `tools/pg-baseline/`:

- `crates/studiofs/tests/destroy_test.rs` (4 ignored tests; CI runs 3, `destroy_full_refuses_active_local_metadata_before_deleting_remote_state` is manual)
- `crates/studiofs/tests/dump_load_test.rs` (5 ignored tests; all 5 run in CI)
- `crates/studiofs/tests/snapshot_cli_test.rs` (5 ignored tests; manual, not selected by CI)
- `crates/studiofs/tests/detached_mount_test.rs` (1 ignored test; manual, not selected by CI)
- `crates/studiofs/src/cli/janitor.rs` and `crates/studiofs/src/cli/janitor/tests/adversarial_live*.rs` (12 ignored tests)

## Characterization Tests Added in PostgreSQL baseline

Seven focused ignored tests were added to pin current PostgreSQL behavior in
previously thin areas:

1. `test_pg_metadata_notify_reconnects_after_backend_termination_and_catches_up`
   (`metadata_notify.rs`): matches the exact `LISTEN` query for the peer's
   channel, verifies termination and backend exit, then waits for the reconnect
   counter and a readiness notification. A subsequent publish must deliver
   another notification and make the entry visible with the fallback poll set
   to 3,600 seconds.
2. `test_pg_fallback_poll_discovers_remote_change_without_notify`
   (`metadata_notify.rs`): injects a foreign event batch into PostgreSQL without
   issuing `pg_notify` while a 1s poll interval is active, verifying
   `fallback_poll_discoveries` increments, `notifications_received` remains
   unchanged, and the peer observes the directory.
3. `id_reservation_pg_allocator_watermarks_persist_monotonically_across_reopen`
   (`inode_allocator.rs`): verifies local inode/payload `reserved_through`
   watermarks persist across a clean close and a single reopen without re-minting
   `next_allocator_namespace` in PostgreSQL and never reuse IDs.
4. `pg_startup_degraded_mode_serves_local_writes_and_recovers_on_reopen`
   (`baseline_chaos.rs`): verifies local-first degraded startup against an
   unreachable loopback port, local reads/writes, reachability error on flush,
   and full publication/convergence after restoring live PostgreSQL.
5. `pg_connection_loss_recovers_pooled_publish_and_sync`
   (`baseline_chaos.rs`): terminates warmed client backends by application
   name, verifies each termination and backend exit, then checks that pooled
   publication and peer sync recover.
6. `pg_aborted_publish_transaction_preserves_cursor_and_retries_cleanly`
   (`baseline_chaos.rs`): injects a PostgreSQL `BEFORE INSERT ON event_log`
   serialization abort (`SQLSTATE 40001`), verifies zero partial `event_log`
   rows and unchanged `local_version`/`flushed_event_seq`, then removes the
   trigger and verifies clean retry and convergence.
7. `pg_baseline_publish_replay_and_checkpoint_timing`
   (`baseline_benchmark.rs`): compact timing benchmark reporting JSON metrics
   for batched publish throughput, peer replay latency, and checkpoint
   publish/bootstrap-read latency. The checkpoint and remote head must match
   the publisher's final metadata version.

## Running the Baseline Gate

Both runners start a disposable `postgres:18-alpine` container bound to
`127.0.0.1` on an ephemeral port, export `STUDIOFS_TEST_PG_DSN` strictly to
child `cargo test` processes (never printing or logging it), preflight every
step with `--ignored --list` and fail if any step matches or runs 0 tests,
write per-step logs and `summary.md` under `target/pg-baseline/<timestamp>/`,
and remove the container on exit. Functional checks use Cargo's test profile.
Both benchmarks use `--release`. The scalability benchmark runs at 1,000 and 10,000 entries with
two samples per size, and the summary records both metric objects. Missing
benchmark output fails the step. PowerShell validates the JSON with
`ConvertFrom-Json`. Bash validates it when `python3` is available.

### Windows + Docker Desktop (Primary)

Ensure Docker Desktop is running, then execute from the repository root:

```powershell
pwsh -NoProfile -File .\tools\pg-baseline\run-pg-baseline.ps1
```

(Windows PowerShell 5.1 is also supported with `powershell -NoProfile -ExecutionPolicy Bypass -File .\tools\pg-baseline\run-pg-baseline.ps1`.)

### macOS / Linux + Docker (or OrbStack)

Ensure the Docker daemon (or OrbStack on macOS) is running, then execute from
the repository root:

```bash
./tools/pg-baseline/run-pg-baseline.sh
```

## Recorded Results

| Platform | Date (UTC) | Git Commit | PostgreSQL Image | Result | Tests Passed | Benchmark Highlights | Artifacts |
| --- | --- | --- | --- | --- | ---: | --- | --- |
| Windows 11 + Docker Desktop (`run-pg-baseline.ps1`) | TODO | TODO | `postgres:18-alpine` | TODO (not yet run on Windows host) | — | TODO | `target/pg-baseline/<timestamp>/summary.md` |
| macOS arm64 + OrbStack (`run-pg-baseline.sh`, original test-profile benchmarks) | 2026-12-04T19:06:00Z | `6f539dff` (+ uncommitted PostgreSQL baseline test/tool changes) | `postgres:18-alpine` | PASS (24/24 steps, 0 failed, 3m 08s) | 251 | Publish: 31.15 batches/s (124.6 entries/s, p50 26.59 ms, p95 33.40 ms); Replay: 107.79 ms (927.7 entries/s); Ckpt publish: 1.31 ms, bootstrap read: 13.20 ms (9,567 B); scalability benchmark (1k entries, 2 samples, 124,566 B): export med 39.96 ms, PG read med 11.75 ms, redb import med 147.15 ms | `target/pg-baseline/20261204T190600Z/summary.md` |
| macOS arm64 + OrbStack (`run-pg-baseline.sh`, release benchmarks) | 2026-12-04T19:22:52Z | `df986999` with local PostgreSQL baseline review changes | `postgres:18-alpine` | PASS (24/24 steps) | 251 | Publish 62.89 batches/s, peer replay 20.37 ms, checkpoint publish 0.23 ms and bootstrap read 4.12 ms. scalability benchmark median export 4.55 ms at 1,000 entries and 33.97 ms at 10,000 entries (two samples per size). | `target/pg-baseline/20261204T192252Z/summary.md` |
