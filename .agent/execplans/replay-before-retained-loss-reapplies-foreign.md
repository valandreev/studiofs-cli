# Reapply winning retained restore state and preserve accepted writes after replay before conflict classification

This ExecPlan is a living document maintained in accordance with [PLANS.md](../PLANS.md). The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must stay up to date as work proceeds.

## Purpose / Big Picture

When two peers race to restore the same trashed entry under different destination names, shared metadata admits the first terminal `Restored` receipt transition (the winner) and rejects the second (the loser). If the losing peer has already replayed the winning peer's committed batches before attempting to publish its own journal—which is now the normal path on the first flush after opening `PgMetaEngine` because `replay_before_publish` starts as `true`, and also happens whenever `sync_metadata()` or background polling runs first—the loser's local serving state must still converge cleanly to the winner's attributes, payload graph, and destination if its restore was pristine, or preserve its own accepted post-restore writes as a rebased pending overlay if it accepted writes after restoring.

After this change, a user running `retained_restore_pg_winner_base_apply_preserves_unjournaled_partial_write_exactly` and the new PostgreSQL and unit regression tests will observe that:
1. `RemoteApplyCoordinator::apply_foreign_batch_in_txn` only exempts `pending_restored_inodes` from peer deletions when the foreign batch actually removes that inode (`removed_inodes.contains(ino)`), preventing unrelated `RemoveAttr` events from grandfathering live pending-restored files into premature `BASE_INODES_TABLE` overwrites.
2. A pristine, locally promoted losing restore resets its serving attributes and regular-file overlay to the winning peer's `BASE_INODES_TABLE` state, emits invalidation intents (`Attributes`, `Content`, and binding invalidation for the removed losing dentry), and updates surviving non-content journal `SetAttr` and `RenameEntry.displaced_set_attr` records.
3. A pristine, unpromoted losing restore (`committed_content_epoch == 0`) installs the winner's `REGULAR_FILE_BASE_TABLE` slice graph when foreign replay had protected base ranges against partial replacement, instead of combining the winner's epoch and size with stale pre-restore object IDs.
4. A non-pristine, locally promoted losing restore recovers its own accepted slice graph from `PublishRegularFileBaseSlices` in its unpublished local journal when foreign replay already overwrote `REGULAR_FILE_BASE_TABLE` with the winner's slices, keeping the accepted write alive above `max(shared_epoch, base_epoch)`.

## Progress

- [x] (2026-12-09 22:18Z) Investigated root cause on branch `fix/replay-before-retained-loss-reapplies-foreign` (`8ff9c2564`), traced `reconcile_losing_retained_restore`, `apply_foreign_batch_in_txn`, `merge_regular_file_base_publish_in_txn`, and `classify_losing_retained_terminal_records_via_ports`, and established the failure modes.
- [x] (2026-12-09 22:22Z) Created this living ExecPlan at `.agent/execplans/replay-before-retained-loss-reapplies-foreign.md`.
- [x] (2026-12-09 23:12Z) Finalized the three PG regression tests in `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs` (including `direct_file` x `sync_first` variants in Test 1 and `promote_before_flush` variants in Test 2) and confirmed all 3 fail RED before any product edits (`left: 2 vs right: 4`, `left: [91001] vs right: [95002]`, `left: [92001, 95001, 92001, 92002] vs right: [93001, 94001, 93001, 93002]`).
- [x] (2026-12-09 23:18Z) Implemented product fixes across `remote_apply.rs`, `redb_engine/replication.rs`, `redb_engine.rs`, `redb_engine/retained.rs`, `shared_metadata/replication/retained.rs`, `shared_metadata/replication/journal.rs`, `pg_engine/retained.rs`, and `shared_metadata/tests.rs`.
- [x] (2026-12-09 23:25Z) Added fast non-ignored unit tests `reconcile_losing_retained_restore_after_foreign_apply_resets_pristine_and_recovers_published_write` (`redb_engine/retained.rs`) and `foreign_unrelated_remove_attr_does_not_grandfather_live_pending_restored_file` (`pg_engine/tests/remote_apply.rs`); both compile cleanly with zero warnings and pass.
- [x] (2026-12-10) Ran the full final verification gate. Unit: `redb_engine::retained::tests::` 26 passed, `foreign_unrelated_remove_attr_does_not_grandfather_live_pending_restored_file` 1 passed, `shared_metadata::tests::` 38 passed, and the whole non-ignored `studiofs-meta --lib` suite 1289 passed. PostgreSQL: `pg_engine::tests::lifecycle::retained_` 16 passed, `test_pg_retained_` 19 passed, `pg_engine::tests::remote_apply::` 45 passed, `pg_engine::tests::replication_backlog::` 8 passed. VFS: `retained_restore_pg_winner_base_apply_preserves_unjournaled_partial_write_exactly` passed 3 of 3 consecutive runs. Static: `cargo clippy -p studiofs-meta --all-targets -- -D warnings` (default and `--features redis`), `cargo fmt --check -p studiofs-meta`, and `git diff --check` are clean.
- [x] (2026-12-10) Updated `Outcomes & Retrospective` and committed locally on `fix/replay-before-retained-loss-reapplies-foreign`.

- [x] (2026-12-10) Review P1 on PR #1153: the shared base-graph reconstruction replaced the graph on every `PublishRegularFileBaseSlices`, while replay merges a partial publication (one that does not cover the committed extent) into the current base. Moved the per-chunk protected merge out of `RedbMetaEngine::merge_regular_file_base_publish_in_txn` into `merge_protected_base_publish_chunk`, added the in-memory `apply_base_publish_to_graph` and `set_base_chunk_in_graph`, and moved the event folding into `SharedRetainedStateFold`, which detects partial publications per batch with `RemoteApplyCoordinator::partial_regular_file_publish_inodes`. Added `shared_metadata::tests::shared_retained_base_graph_merges_a_partial_winner_publish_like_replay`, which compares the reconstruction with replay's resolved content over the whole file. With the old replace semantics the test fails: blocks 0 and 2 resolve to holes instead of objects 81001 and 81003. Re-ran the gate: `studiofs-meta --lib` 1290 passed; PostgreSQL `retained_` 16, `test_pg_retained_` 19, `remote_apply` 45, `replication_backlog` 8; the VFS regression 3 of 3; clippy (default and `--features redis`), fmt and `git diff --check` clean.

- [x] (2026-12-10) Review CRITICAL on PR #1153 (`redb_engine/retained.rs:880`): when B published its restored generation locally and then accepted a normal write, that write started a newer generation (`content_epoch > restore_epoch`) and reconciliation skipped it with `continue`. Added `pg_engine::tests::lifecycle::retained_losing_restore_later_generation_write_survives_replay_before_flush` (variants: later write left in overlay, later write also published locally). Before the fix the overlay variant kept B below the winner's epoch, and the published variant lost B's write entirely (`[92001, 95001, 92001, 92002]` instead of `[93001, 94001, 93001, 93002]`). Removed the skip and, for a pending overlay above a local publication, rebased `layer_overlay_over_published(published graph, overlay)` so the overlay's partial rewrite stays on top of B's published graph. Re-ran the gate: `studiofs-meta --lib` 1290 passed; PostgreSQL `retained_` 17, `test_pg_retained_` 19, `remote_apply` 45, `replication_backlog` 8; the VFS regression 3 of 3; clippy (default and `--features redis`), fmt and `git diff --check` clean.

- [x] (2026-12-10) Review on PR #1153 at `d56d479b1`. CRITICAL (`redb_engine/retained.rs:945`): after the rebase, ranges B's accepted graph leaves uncovered fell through to the winner's base. WARNING (`redb_engine/retained.rs:87`): re-adding already charged slices through overlay mutation double-counted `USED_SPACE`. Extended `retained_losing_restore_later_generation_write_survives_replay_before_flush` to four variants (later write in overlay or published, dense or sparse; the sparse variant has B write past its EOF where A has data) and to assert `USED_SPACE` is unchanged by reconciliation. Before the fix, `USED_SPACE` grew from 134217872 to 201326800, and with the mask disabled the sparse variant read `[93001, 93002, 95001, 94001]` instead of `[93001, 93002, 94001]`. Fixed with `mask_foreign_base_chunks` (a whole-chunk tombstone, clipped to the file size, below the accepted slices of every chunk the base holds) and by restoring `USED_SPACE` around the rebase mutation. Re-ran the gate: `studiofs-meta --lib` 1290 passed; PostgreSQL `retained_` 17, `test_pg_retained_` 19, `remote_apply` 45, `replication_backlog` 8; the VFS regression 3 of 3; clippy (default and `--features redis`), fmt and `git diff --check` clean.

## Surprises & Discoveries

- Observation: `retained_restore_pg_winner_base_apply_preserves_unjournaled_partial_write_exactly` began failing deterministically after commit `d695938e1` (`fix: gate the first publication after engine open on replay to head`, PR #1143, SFS-1172) initialized `replay_before_publish` to `true`, even though the underlying bug already existed on `dd0d8aff3` whenever `sync_metadata()` ran before `flush_metadata()`.
  Evidence: Running `b_meta.sync_metadata()` manually before `b_meta.flush_metadata()` on `dd0d8aff3` reproduced the exact panic (`left: 2, right: 4`).
- Observation: `PgMetaEngine::shared_retained_content_epochs(&[])` is called by `retained_content_epochs_replay_gap_does_not_discard_healthy_pool_connection` (`crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs:8431`) with an empty event slice specifically to exercise checkpoint and event-tail replay-gap handling.
  Evidence: Reading `crates/studiofs-meta/src/shared_metadata/replication/retained.rs` and searching all callers of `shared_retained_content_epochs`. Because `shared_retained_content_epochs_via_ports` is now used only from `#[cfg(test)]`, it carries `#[cfg(test)]` to keep non-test builds warning-free.
- Observation: **Bug 0 in `RemoteApplyCoordinator::apply_foreign_batch_in_txn` (`remote_apply.rs:1835-1844`)**: when a foreign directory-restore batch contained an unrelated `RemoveAttr` (e.g., removing the winner's temporary `stage` dir), `pending_restored_inodes_in_txn` returned ALL pending restored inodes (even non-removed live files) and extended `removed_inodes_with_local_regular_file_state` without filtering to `removed_inodes.contains(ino)`. That caused `grandfather_removed_local_regular_file_attrs_in_txn` to emit a synthetic `SetAttr` that `apply_replica_serving_state_in_txn` -> `stale_ready_regular_file_base_attr_in_txn` (`redb_engine/replication.rs:2057-2079`) used to overwrite B's `INODES_TABLE` from `BASE_INODES_TABLE` *before* conflict classification—masking Bug 1 in directory restores while breaking `later_content_write` epoch checks for Bug 3!
  Evidence: Captured via `Backtrace::force_capture()` inside `set_inode_in_txn` during Test 1 vs `vfs_test.rs` diagnostics; fixed by intersecting `pending_restored_inodes` with `removed_inodes`.
- Observation: In `retained_losing_restore_pristine_promoted_reapplies_winner_after_replay_before_flush` (`direct_file=true`), single-file `restore_retained_entry` emits hidden stage creation -> visible `AddEntry(ROOT_INO, b"outside", file.ino)` -> hidden `RemoveAttr(stage)`, so draining the surviving journal to `pending_ops == 0` takes up to two flush cycles (matching the bounded flush loop in `vfs_test.rs:5674`).
  Evidence: Running Test 1 after Step 2 and Step 2b; with a bounded drain loop (`for _ in 0..4`), all 4 (`direct_file` x `sync_first`) variants passed (`1 passed; 0 failed`).

## Decision Log

- Decision: Fix losing-restore reconciliation inside `RedbMetaEngine::reconcile_losing_retained_restore` and `classify_losing_retained_terminal_records_via_ports`, rather than silently retiring losing restores inside `apply_decoded_batches_in_txn`.
  Rationale: Multiple callers and integration tests (`vfs_test.rs:5815`, `lifecycle.rs:10909, 11235, 11610`) explicitly assert that `flush_metadata()` or `flush_due_pending()` returns an error mentioning `"retained"` when a losing restore conflicts with shared authority.
  Date/Author: 2026-12-09 / Plan
- Decision: Gather shared `RegularFileBaseState` alongside `max_content_epoch` in `shared_retained_file_states_via_ports` (gated by `required_base_content_identity` when the checkpoint cut is ahead of `local_version`) rather than rewinding `local_version` or replaying all foreign batches a second time.
  Rationale: Rewinding `local_version` risks replay gaps if event-log pruning advanced and duplicates replay across all unrelated inodes, whereas reconstructing the target inode's base graph from the already-fetched checkpoint and event tail is scoped, atomic within the `reconcile_losing_retained_restore` write transaction, and reuses the existing checkpoint+tail scan already performed for `shared_retained_content_epochs_via_ports`.
  Date/Author: 2026-12-09 / Plan
- Decision: Clear `pending_visible_window` and `pending_hidden_window` in `LocalJournal::complete_local_event_ranges_locked` after releasing the `local_event_progress` guard.
  Rationale: `reconcile_losing_retained_restore` rewrites `EVENT_LOG_TABLE` entries in place before `complete_local_event_ranges` retires the losing index, so clearing cached pending-window projections prevents stale projections from surviving across in-place journal rewrites while obeying canonical lock ordering (`local_position_lock -> pending_state -> pending_*_window` without nesting `local_event_progress`).
  Date/Author: 2026-12-09 / Plan

- Decision: Reconstruct the shared base graph with replay's own merge, treating every tail batch as foreign (`own_publish = false`), rather than replacing the graph on each publication.
  Rationale: A partial publication carries only the ranges it rewrote; replacing the graph dropped every untouched range while the size stayed correct, so reads of those ranges returned holes. A peer that replays the same batches fresh treats them all as foreign, and that is the state every peer converges to. Sharing `merge_protected_base_publish_chunk` keeps the two paths from drifting.
  Date/Author: 2026-12-10 / Review P1 on PR #1153

- Decision: Rebase a later-generation write (`content_epoch > restore_epoch`) instead of skipping it, layering its pending overlay above B's latest unpublished local publication.
  Rationale: A write after a local publication holds only the ranges it rewrote in overlay; the rest of the accepted file lives in B's published graph, which foreign replay may already have replaced in REGULAR_FILE_BASE_TABLE. Overlay mutation appends slices in list order with rising slice order, so passing the published slices first and the overlay slices last reproduces what B's reads saw before reconciliation.
  Date/Author: 2026-12-10 / Review CRITICAL on PR #1153

- Observation: Cross-peer convergence of a sparse file is limited by a replay rule outside this change. `RemoteApplyCoordinator::batch_publish_payload_covers_range` ignores tombstones, so any publication with a hole inside its committed extent is classified as partial, and a peer merges it while keeping its own data in those ranges. In the sparse variant B reads correctly, but after B publishes, A still reads `[92001, 92002, 95001, 94001]`. The test therefore compares cross-peer bytes only for dense files.
  Evidence: the sparse variant of `retained_losing_restore_later_generation_write_survives_replay_before_flush` with a cross-peer byte assertion, and the coverage code in `crates/studiofs-meta/src/shared_metadata/replication/remote_apply.rs`.

## Outcomes & Retrospective

The deterministic VFS failure `retained_restore_pg_winner_base_apply_preserves_unjournaled_partial_write_exactly` (`left: 2, right: 4`) now passes, and the three new PostgreSQL regressions in `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs` that reproduced it at the metadata layer went from red to green. A losing restore now converges to the winner whether foreign replay ran before conflict classification (the default first flush after open, because `replay_before_publish` starts `true`) or after it. A pristine loser takes the winner's attributes and base slice graph, and a loser with accepted post-restore writes keeps them as a rebased overlay above both the shared and the local base epoch.

The `replay_before_publish` gate from SFS-1172 stays as it is. Reverting it would have reintroduced duplicate publication after a lost reply, and the defect was in losing-restore reconciliation, which already failed on `dd0d8aff3` whenever `sync_metadata()` ran before `flush_metadata()`.

During the final gate, `#[expect(clippy::too_many_arguments)]` on the test-only `shared_retained_content_epochs_via_ports` was removed: that wrapper has seven parameters, which is within the lint limit, so the expectation was unfulfilled and failed `-D warnings`.

Remaining gaps: no mounted FUSE/WinFSP E2E scenario was run, and the Redis backend shares this code path through the port abstraction but was not exercised by a live Redis retained-restore race test.

## Context and Orientation

In `studiofs-meta`, local metadata is served from `redb` (`crates/studiofs-meta/src/redb_engine/`). Shared remote state is separated into `BASE_*` tables (`BASE_INODES_TABLE`, `BASE_DENTRIES_TABLE`, `REGULAR_FILE_BASE_TABLE`, etc.) and local serving/overlay tables (`INODES_TABLE`, `DENTRIES_TABLE`, `REGULAR_FILE_OVERLAY_TABLE`, `INODE_LIFECYCLE_TABLE`, and `EVENT_LOG_TABLE`).

When a client restores a retained trash entry via `RedbMetaEngine::restore_retained_entry` (`crates/studiofs-meta/src/redb_engine/retained.rs:493`), it updates the `RETAINED_RECEIPT_XATTR` xattr to `RetainedEntryState::Restored { parent, name }`, adopts staged payloads onto regular file inodes under a new `content_epoch` (`restore_epoch`) with `committed_content_epoch = 0`, renames `receipt/data` to `(parent, name)`, and journals the transition. The client may also locally promote those uploaded payloads via `publish_regular_file_overlay_to_base_if_matches` (`crates/studiofs-meta/src/redb_engine/payload_objects.rs:756`), which moves slices from `REGULAR_FILE_OVERLAY_TABLE` to `REGULAR_FILE_BASE_TABLE`, sets `committed_content_epoch = content_epoch` and `upload_state = UploadState::Ready`, and appends `PublishRegularFileBaseSlices` and `SetAttr` events to `EVENT_LOG_TABLE`.

During `PgMetaEngine::flush_local_replication` (`crates/studiofs-meta/src/pg_engine/replication_flush.rs:93`), `LocalJournal::flush_pending_claimed_batch_with_restore` (`crates/studiofs-meta/src/shared_metadata/replication/flush.rs:194`) runs `catch_up_to_remote_head_locked()` first whenever `replay_before_publish` is `true` (including on the first flush after opening `PgMetaEngine`). If peer A already published its own `Restored` winner, B's `catch_up_to_remote_head_locked()` replays A's batches via `RemoteApplyCoordinator::apply_decoded_batches_in_txn` (`crates/studiofs-meta/src/shared_metadata/replication/remote_apply.rs:2794`), updating `BASE_INODES_TABLE` (and sometimes `REGULAR_FILE_BASE_TABLE`). Then B tries to publish its own restore batch, PostgreSQL rejects the retained receipt conflict, and `flush_pending_claimed_batch` invokes `classify_losing_retained_terminal_records_via_ports` (`crates/studiofs-meta/src/shared_metadata/replication/retained.rs:288`), which calls `RedbMetaEngine::reconcile_losing_retained_restore` (`crates/studiofs-meta/src/redb_engine/retained.rs:638`).

Previously, `reconcile_losing_retained_restore` assumed `catch_up_to_remote_head_locked()` had not yet run, causing three failures when foreign replay ran first:
1. Pristine locally promoted restores (`current.committed_content_epoch == restore_epoch`) skipped resetting `INODES_TABLE` to `BASE_INODES_TABLE` because line 909 required `current.committed_content_epoch == 0`; also, the reset path omitted `invalidate_replica_inode`, did not update surviving non-content `SetAttr` events in `rows[end + 1..]`, and placed an early `if current.content_epoch > restore_epoch { continue; }` check before retiring pristine events.
2. Pristine unpromoted restores (`current.upload_state != UploadState::Ready`, `REGULAR_FILE_OVERLAY_TABLE` non-empty) caused foreign replay to preserve old base slices in `REGULAR_FILE_BASE_TABLE` via `base_range_preserve_inodes` while updating `BASE_INODES_TABLE` to the winner's newer attr; then `reconcile_losing_retained_restore` cleared the overlay and reset serving to `BASE_INODES_TABLE`, pairing the winner's size/epoch with stale pre-restore slice objects.
3. Non-pristine locally promoted restores (`later_content_write == true`, `is_fully_published_regular_file` or size-only mutation after local publish) had `REGULAR_FILE_BASE_TABLE` overwritten by A's `PublishRegularFileBaseSlices` during foreign replay because `REGULAR_FILE_OVERLAY_TABLE` was empty and `recent_flush` was `None`; `reconcile_losing_retained_restore` then read A's overwritten slices from `REGULAR_FILE_BASE_TABLE` and nooped B's `PublishRegularFileBaseSlices` journal event, losing B's accepted post-restore write.

## Plan of Work

First, add three PostgreSQL regression tests in `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs` directly after `retained_losing_restore_published_write_advances_past_checkpointed_winner_epoch` and verify that all three fail red before modifying product code.

Second, adjust visibility on `invalidate_replica_inode` and `replica_content_identity_changed` in `crates/studiofs-meta/src/redb_engine/replication.rs` (`pub(super) fn`) and `regular_file_chunk_state_from_slices` in `crates/studiofs-meta/src/redb_engine/chunk_state.rs` (`pub(crate) fn`) so `redb_engine::retained` and `shared_metadata::replication::retained` can reuse existing helpers without duplicating logic.

Third, define `SharedRetainedBaseGraph` and `SharedRetainedFileState` in `crates/studiofs-meta/src/redb_engine/retained.rs`, and update `reconcile_losing_retained_restore` to:
- use a `BTreeMap<u64, MetaEvent>` for journal replacements so regular-file and directory `nlink` rewrites on the same `RenameEntry` sequence compose without colliding;
- in the `later_content_write` branch, recover B's accepted slices from the latest `MetaEvent::PublishRegularFileBaseSlices` for `ino` in `rows[end + 1..]` when `is_fully_published_regular_file(&current)` or when `REGULAR_FILE_OVERLAY_TABLE` is empty for a non-zero file, compute `shared_epoch` using both `shared_file_states` and `base_attr`, and invalidate the inode after rebasing;
- in the pristine (`!later_content_write`) branch, place `if current.content_epoch > restore_epoch` inside `later_content_write` only, widen the reset guard to `current.content_epoch == restore_epoch && (current.committed_content_epoch == 0 || current.committed_content_epoch == restore_epoch)`, install `base_graph.chunk_slices` into `REGULAR_FILE_BASE_TABLE` when authorized by `required_base_content_identity`, update surviving non-content `SetAttr` and `RenameEntry.displaced_set_attr` events for `ino` in `rows[end + 1..]`, preserve later non-content attribute updates when resetting `INODES_TABLE`, compute `content_changed` before `set_inode_in_txn`, and invoke `invalidate_replica_inode` when attrs or content changed;
- call `invalidate_serving_binding_in_txn` before removing the losing dentry overlay.

Fourth, in `crates/studiofs-meta/src/shared_metadata/replication/retained.rs`, implement `shared_retained_file_states_via_ports` (reconstructing `base_chunks` from `checkpoint.regular_file_base` and replaying `PublishRegularFileBaseSlices`, `RemoveRegularFileGraph`, and `RemoveAttr` through `local_version`, or supplying `required_base_content_identity` when the checkpoint cut exceeds `local_version`), keep `shared_retained_content_epochs_via_ports` delegating to it without skipping empty `inodes`, and pass `local_version` from `PgMetaEngine::losing_retained_terminal_records` (`crates/studiofs-meta/src/pg_engine/retained.rs`). Clear cached pending-window projections in `LocalJournal::complete_local_event_ranges_locked` (`crates/studiofs-meta/src/shared_metadata/replication/journal.rs`) after dropping `progress`.

Fifth, add a non-ignored unit test `reconcile_losing_retained_restore_after_foreign_apply_resets_pristine_and_recovers_published_write` in `crates/studiofs-meta/src/redb_engine/retained.rs` covering all three scenarios locally, then run the full targeted verification suite.

## Concrete Steps

All commands run from `/Volumes/Storage/dev/studiofs`. When PostgreSQL tests run, `.env` is sourced in-shell without printing secret values.

1. Completed before product edits (red check, all 3 failed):
       set -a && source .env && set +a && cargo test -p studiofs-meta --lib pg_engine::tests::lifecycle::retained_losing_restore_pristine_promoted_reapplies_winner_after_replay_before_flush -- --ignored --exact --nocapture
       set -a && source .env && set +a && cargo test -p studiofs-meta --lib pg_engine::tests::lifecycle::retained_losing_restore_pristine_unpublished_reapplies_winner_base_after_replay_before_flush -- --ignored --exact --nocapture
       set -a && source .env && set +a && cargo test -p studiofs-meta --lib pg_engine::tests::lifecycle::retained_losing_restore_published_post_restore_write_survives_replay_before_flush -- --ignored --exact --nocapture
2. Remaining final verification gate (run after pause):
       cargo test -p studiofs-meta --lib redb_engine::retained::tests::
       cargo test -p studiofs-meta --lib pg_engine::tests::remote_apply::foreign_unrelated_remove_attr_does_not_grandfather_live_pending_restored_file -- --exact
       cargo test -p studiofs-meta --lib shared_metadata::tests::
       set -a && source .env && set +a && cargo test -p studiofs-meta --lib pg_engine::tests::lifecycle::retained_ -- --ignored --nocapture
       set -a && source .env && set +a && cargo test -p studiofs-meta --lib pg_engine::tests::lifecycle::test_pg_retained_ -- --ignored --nocapture
       set -a && source .env && set +a && for i in 1 2 3; do cargo test -p studiofs-vfs --test vfs_test retained_restore_pg_winner_base_apply_preserves_unjournaled_partial_write_exactly -- --ignored --exact || exit 1; done
       cargo clippy -p studiofs-meta --all-targets -- -D warnings
       cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings
       cargo fmt --check
       git diff --check
3. Commit locally on `fix/replay-before-retained-loss-reapplies-foreign` (no push, no PR):
       fix: reconcile losing retained restores after foreign replay before flush

## Validation and Acceptance

Acceptance requires:
- The 3 new PostgreSQL tests in `crates/studiofs-meta/src/pg_engine/tests/lifecycle.rs` fail before the product change and pass after.
- `cargo test -p studiofs-meta --lib redb_engine::retained::tests::` passes all unit tests including `reconcile_losing_retained_restore_after_foreign_apply_resets_pristine_and_recovers_published_write`.
- `cargo test -p studiofs-meta --lib pg_engine::tests::remote_apply::foreign_unrelated_remove_attr_does_not_grandfather_live_pending_restored_file -- --exact` passes.
- `cargo test -p studiofs-meta --lib shared_metadata::tests::` passes.
- All 16 `pg_engine::tests::lifecycle::retained_*` tests and all 19 `pg_engine::tests::lifecycle::test_pg_retained_*` tests pass.
- `retained_restore_pg_winner_base_apply_preserves_unjournaled_partial_write_exactly` in `studiofs-vfs` passes 3 consecutive times (`1 passed; 0 failed`).
- `cargo clippy -p studiofs-meta --all-targets -- -D warnings`, `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings`, `cargo fmt --check`, and `git diff --check` succeed with zero warnings or errors.

## Idempotence and Recovery

All database test helpers allocate isolated PostgreSQL test volumes via `PgTestVolume::new` and temporary workspace directories via `studiofs_test_support::workspace_target_tempdir`, so rerunning tests is safe and idempotent. Production reconciliation in `reconcile_losing_retained_restore` remains idempotent because retired journal entries become `RemoveLocalEntry` no-ops and repeated calls skip already-reconciled records.

## Artifacts and Notes

Pause-point checks already observed green:
- New unit test `redb_engine::retained::tests::reconcile_losing_retained_restore_after_foreign_apply_resets_pristine_and_recovers_published_write`: 1 passed, 0 failed.
- New unit test `pg_engine::tests::remote_apply::foreign_unrelated_remove_attr_does_not_grandfather_live_pending_restored_file`: 1 passed, 0 failed.
- Before adding the two new unit tests above: `retained_losing_restore_pristine_promoted_reapplies_winner_after_replay_before_flush` passed (1 passed), and after Step 2 edits: `redb_engine::retained::tests::` (25 passed), `shared_metadata::tests::` (38 passed), `test_pg_retained_*` (19 passed), remaining 15 `retained_*` tests (15 passed), and `vfs_test::retained_restore_pg_winner_base_apply_preserves_unjournaled_partial_write_exactly` (1 passed). All must be re-run cleanly after final edits in Step 4.

## Interfaces and Dependencies

In `crates/studiofs-meta/src/redb_engine/retained.rs` (re-exported via `crate::redb_engine`):
- `pub(crate) struct SharedRetainedBaseIdentity { pub(crate) content_epoch: u64, pub(crate) size: u64, pub(crate) committed_content_epoch: u64, pub(crate) committed_size: u64 }`
- `pub(crate) struct SharedRetainedBaseGraph { pub(crate) required_base_content_identity: Option<SharedRetainedBaseIdentity>, pub(crate) chunks: Vec<(crate::schema::ChunkId, Vec<crate::schema::SliceRecord>)> }`
- `pub(crate) struct SharedRetainedFileState { pub(crate) content_epoch: u64, pub(crate) base_graph: Option<SharedRetainedBaseGraph> }`
- `RedbMetaEngine::reconcile_losing_retained_restore(&self, loser: &RetainedEntry, winner: &RetainedEntry, unpublished_start: u64, shared_file_states: &HashMap<Ino, SharedRetainedFileState>) -> MetaResult<()>`

In `crates/studiofs-meta/src/shared_metadata/replication/retained.rs`:
- `pub(crate) async fn shared_retained_file_states_via_ports(..., local_version: i64, ...) -> MetaResult<HashMap<Ino, SharedRetainedFileState>>`
- `pub(crate) async fn classify_losing_retained_terminal_records_via_ports(..., local_version: i64, ...) -> MetaResult<RetainedLosses>`
- `#[cfg(test)] pub(crate) async fn shared_retained_content_epochs_via_ports(...) -> MetaResult<HashMap<Ino, u64>>`
