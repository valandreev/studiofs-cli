# Walk local subtrees and wait for captured publication

Maintain this living plan according to .agent/PLANS.md.

## Purpose and context

SFS-1099 and SFS-1100 let a mounted worker report recursive status and wait for
the generations it found. A generation is one inode's content epoch. The
watermark is the exclusive end of the local journal. The durable cursor is the
first event still awaiting acknowledgement. The mounted process can check both
locally. This builds on .agent/execplans/per-inode-sync-status.md and ADR 0016.

## Progress

- [x] (2026-12-26 14:38Z) Verified clean isolated branch at 6f6d2d2c5, both tickets, contract and event paths.
- [x] (2026-12-26 14:44Z) Exercised the bounded traversal. 22 VFS tests and the redb snapshot rename test passed.
- [x] (2026-12-26 14:50Z) 30 VFS tests passed, including the first capture and notification races. Requested independent review on the temporary base.
- [x] (2026-12-26 14:54Z) Reproduced loss of proof on journal pruning and passed the extended four-test metadata filter.
- [x] (2026-12-26 15:00Z) Checked delayed notifications, expiry and writes during enumeration.
- [x] (2026-12-26 15:08Z) Checked both crates, inspected the patch and addressed findings from independent Gemini review of the provisional patch.
- [x] (2026-12-26 15:16Z) Rebased on the verified correction 4beefe970, then replayed the four commits on 8295b618b.

## Surprises & Discoveries

Ordinary VFS readdir may create trash and hydrate caches. The redb finalizer
journals PublishRegularFileBaseSlices followed by a ready SetAttr, even for
empty drafts which advance from epoch zero to one.

## Decision Log

On 2026-12-26 Codex chose a short-lived redb read snapshot to keep name and
epoch capture coherent across renames. Keep only values between wait steps.
Use the exclusive end of the matching finalization to avoid chasing new writes.

At 14:53Z Codex replaced scanning the journal on resume. The shared poller
prunes acknowledged rows, so a delayed waiter could lose proof even after
successful replication. In crates/studiofs-meta/src/publication_progress.rs
register before capture, then seal the list of pending epochs and keep their
earliest matching positions in memory. During the walk, reject the capture
if more than 65,536 publication receipts arrive. Retain at most eight tokens
for five minutes each. The mount owns them and no database is held open by a token.

## Plan of work and milestones

First add a bounded read visitor under crates/studiofs-meta/src/redb_engine
and forward it through the mounted metadata traits. In
crates/studiofs-vfs/src/vfs/path_status walk iteratively, keep parent indices
and names for aliases, and sum the existing per-inode observations once.
Then use the same walk for capture. Observe the journal and the lifecycle
through local metadata, register for progress before checking, and return
progress at the deadline. Store expiring UUID tokens on StudioVfs. Do not
modify persisted data, flush writers or contact services.

## Concrete steps and acceptance

From the repository root run the following focused commands. Verify nonzero
counts, truncation and cancellation without false success, and that the
cursor must cover the captured generation's own finalization.

    cargo test -p studiofs-vfs --lib -- path_status writer_stack_tracks_dirty_bytes writer_stack_inode_reset writer_stack_reassigns_handle writer_stack_finish_cleans_closed process_upload_cancels deleted_upload_cleanup
    cargo test -p studiofs-meta --features redis --lib -- path_snapshot publish_regular_file_overlay outbound_ack_snapshot zeroio_delete_before_publish
    cargo check -p studiofs-meta -p studiofs-vfs
    cargo clippy -p studiofs-meta -p studiofs-vfs --all-targets --features studiofs-meta/redis -- -D warnings
    cargo fmt --all -- --check
    git diff --check

## Idempotence and recovery

Tests use disposable local stores under target. Re-run the same filters
after corrections. Keep the prior branch and shared artifacts intact.

## Outcomes & Retrospective

The old directory reads changed names across a rename and omitted excluded
roots. The new visitor stopped after one child and retained the captured names.
Both shared fixtures failed when checked against the initial watermark alone.
Use cargo test -p studiofs-meta --features redis --lib path_snapshot to include
the scripted Redis OSS adapter. Live services and mounted
platform gates are outside this batch.

Initial revision records the dependency, evidence and acceptance boundary.

Second revision records traversal results and the shared fixture filter.

Third revision records the pruning regression and transient observation limits.

## Integration notes

SFS-1097/1098 at 6f6d2d2c5 is provisional. Its author owns ACL evidence,
peer lifecycle, trash descendants and pending-byte handoffs. Reconcile
the extracted evidence_in_snapshot method in
crates/studiofs-meta/src/redb_engine/inodes.rs with their corrected reader.
Keep the view parameter in crates/studiofs-vfs/src/vfs/path_status.rs so
the dentry, lifecycle and watermark come from one transaction. The mounted
runtime forwards the additional read through MetaInodes. Use only a corrected,
independently verified base for integrated review.

A delayed pre-capture receipt once replaced the required end of 12 with 10.
The watch now rejects positions at or below the original end. A write after
the traversal's first yield once changed a completed snapshot to progress.
Capturing volatile epochs before opening the read view fixed that interleaving.
The five focused metadata tests and 33 VFS path tests then passed.

Fourth revision records the dependency and the two capture race controls.

## Provisional review and local validation

The baseline cargo test -p studiofs-vfs --lib path_status ran 19 passing tests.
The initial traversal controls failed once each for omitted exclusions and
inconsistent names after rename. Three initial barrier controls failed on the
zero draft, causal acknowledgement and the handle warning. Both shared fixtures
failed with the initial watermark alone. The pruning, delayed receipt,
interleaved write and capacity controls each reproduced one failure.

On 2026-12-26 Gemini reviewed an earlier patch. Four additional VFS tests failed
on queued SetAttr, staged data mixed with a buffered handle, cross-platform trash
and hidden names consuming the budget. A metadata test failed on lifecycle
notification and a VFS test failed on deletion cleanup notification. All now
pass. The two expanded test commands above passed 50 VFS and 16 metadata tests.
These are local synthetic fixtures. The shared tests exercise local journal and
publication code with a PostgreSQL engine fixture and a scripted Redis OSS
adapter. Neither transport connects to a service.

Wait for the namespace drainer's fixed admission prefix with cancellation before
opening the capture view. That view defines the journal cut. Include detached
or staged data even when a handle retains a partial buffer. Keep the notification
for deletion cleanup armed only for waits that observed an outstanding deletion.
The local overlay and deferred degradation flags are sticky on this mount.
The shared lifecycle can recover and now wakes waiters on each transition.
The barrier stores no path list and requests no object accounting. It retains
one target per tracked regular file and reuses one read transaction per evaluation.
Expiry is checked at admission and resume, without a background cleanup task.

The corrected dependency candidate 4beefe970 changes the same reader, writer
and observation files. During integration preserve the corrected lifecycle
derivation and stable observation checks. Reuse has_detached_slices in the
writer stack. The new test module is separate to avoid conflicting with added
per-inode tests. The earlier review does not cover the integrated revision.

## SFS-1099 and SFS-1100 file scope

    .agent/execplans/subtree-publication-barrier.md
    crates/studiofs-meta/src/engine.rs
    crates/studiofs-meta/src/lib.rs
    crates/studiofs-meta/src/pg_engine.rs
    crates/studiofs-meta/src/pg_engine/local_traits.rs
    crates/studiofs-meta/src/pg_engine/tests/replication_backlog.rs
    crates/studiofs-meta/src/publication_progress.rs
    crates/studiofs-meta/src/read_only.rs
    crates/studiofs-meta/src/redb_engine.rs
    crates/studiofs-meta/src/redb_engine/fs_ops.rs
    crates/studiofs-meta/src/redb_engine/inodes.rs
    crates/studiofs-meta/src/redb_engine/path_snapshot.rs
    crates/studiofs-meta/src/redb_engine/payload_objects.rs
    crates/studiofs-meta/src/redb_engine/replication.rs
    crates/studiofs-meta/src/redb_engine/tests/namespace.rs
    crates/studiofs-meta/src/redb_engine/tests/txn.rs
    crates/studiofs-meta/src/redis_engine/publish.rs
    crates/studiofs-meta/src/shared_metadata/replication/journal.rs
    crates/studiofs-vfs/src/lib.rs
    crates/studiofs-vfs/src/local_dirty.rs
    crates/studiofs-vfs/src/runtime.rs
    crates/studiofs-vfs/src/vfs.rs
    crates/studiofs-vfs/src/vfs/bootstrap.rs
    crates/studiofs-vfs/src/vfs/path_status.rs
    crates/studiofs-vfs/src/vfs/path_status/barrier.rs
    crates/studiofs-vfs/src/vfs/path_status/subtree.rs
    crates/studiofs-vfs/src/vfs/path_status/tests.rs
    crates/studiofs-vfs/src/vfs/path_status/tests/subtree_barrier.rs
    crates/studiofs-vfs/src/vfs/sync_ops.rs
    crates/studiofs-vfs/src/vfs/upload_lifecycle/worker.rs
    crates/studiofs-vfs/src/vfs/writer_stack.rs

Fifth revision records the review controls, validation, file scope and pending integration.

## Integrated verification for SFS-1096 through SFS-1100

The first rebase produced f5b6541cb. Two conflicts concerned lifecycle evidence
in redb and the VFS observation. Use the reviewed peer-aware derivation in the
pinned transaction and retain the reviewed stability check after the observation.
The writer stack can reuse the reviewed has_detached_slices helper. The second
rebase produced d831d1d5a with four unchanged patches according to git range-diff.
The macOS timing change is already in the base. The union of the 24 earlier
paths and 31 paths above contains 43 unique files, with 12 in common.

The combined VFS test first passed 94 cases and failed one. A draft moved to
trash after the root was enumerated inherited the current live exclusion even
though the pinned view still contained a tracked name. The barrier incorrectly
returned Synced. Use the pinned path for descendants, pruning at the trash root.
Continue checking live ancestry for direct observations and requested roots.
The separate integration commit isolates this change for review.

Run the following from the repository root with its existing target directory.

    cargo test --offline -p studiofs-vfs --lib -- path_status lock_order::tests sync_safety_ writer_stack_lock_order_ trash_ancestor_check writer_stack_detached_completed_block writer_stack_retries_transient_materialization_failure targeted_attribute_invalidation_keeps_unrelated_observation_admissible semantic_invalidation_rejects_inflight_attribute_observation writer_stack_tracks_dirty_bytes writer_stack_inode_reset writer_stack_reassigns_handle writer_stack_finish_cleans_closed process_upload_cancels deleted_upload_cleanup
    cargo test --offline -p studiofs-meta --features redis --lib -- inode_sync_evidence stale_local_only_lifecycle_without_overlay attr_only_lifecycle_overlay_does_not_block overlay_visibility_ get_inode_lifecycle_recomputes mark_uploaded_overlay_rebuilds zeroio_unlink_open_handle_marks_unpublished_epoch_deleted_before_publish redb_engine::tests::test_acl_ acknowledged_self_removals_retire_xattr_tombstones path_snapshot publish_regular_file_overlay outbound_ack_snapshot zeroio_delete_before_publish
    cargo test --offline -p studiofs-cache --lib -- local_backend_object_stats snapshot_pending_for_ino has_pending_for_ino
    cargo check --offline -p studiofs-cache -p studiofs-meta -p studiofs-vfs
    cargo clippy --offline -p studiofs-cache -p studiofs-meta -p studiofs-vfs --all-targets --features studiofs-meta/redis -- -D warnings
    cargo metadata --offline --locked --no-deps --format-version=1
    cargo fmt --all -- --check
    git diff --check 8295b618b

After the fix 95 VFS tests passed, including 50 path status cases. The 30
metadata cases passed with synthetic PostgreSQL and scripted Redis OSS
coverage. Four cache controls passed. Check, strict all-target Clippy,
formatting and diff checks passed. Locked metadata reported version 0.3.3
for all 12 workspace packages. No live or mounted scenarios were run.

Sixth revision records the two rebases, the integration regression and the
focused verification for independent review.

## Independent review follow-up on d6a8fcacd

Three tests failed before the repair. The VFS unlink and last release timed
out, replacing an empty draft by rename left a pending target, and walking
a scratch directory with a zero budget failed with InodeNotFound. All three
passed on the first focused rerun.

The VFS retains a displaced final link until guarded orphan finalization.
Open unlink uses the same guard. A deferred-delete row means the inode could
still be live or awaiting a retained purge decision, even after the last
handle closes. Only a successful removal transaction can retire this
obligation. Send the committed epoch bounds to active publication watches,
excluding already published epochs, uploaded cleanup and unrelated journal
positions. Recheck local writers, pending uploads and handles before releasing
the target. Notify after the runtime cleanup finishes. No additional recovery
rows, deletion events or GC operations are needed.

The zero-budget branch keeps access checks and uses the existing scratch-aware
read-only evidence without object accounting. A valid root returns a truncated
result. The public VFS, token and progress types are unchanged.

The rerun uses the same target directory, cache tests and static checks as
above. The widened VFS and metadata filters include the earlier cases.

    cargo test --offline -p studiofs-vfs --lib -- barrier_vfs_ subtree_zero_budget_scratch
    cargo test --offline -p studiofs-vfs --lib -- path_status lock_order::tests sync_safety_ writer_stack_lock_order_ trash_ancestor_check writer_stack_detached_completed_block writer_stack_retries_transient_materialization_failure targeted_attribute_invalidation_keeps_unrelated_observation_admissible semantic_invalidation_rejects_inflight_attribute_observation writer_stack_tracks_dirty_bytes writer_stack_inode_reset writer_stack_reassigns_handle writer_stack_finish_cleans_closed process_upload_cancels deleted_upload_cleanup displaced_entry_ unlink_of_open_hardlink_keeps_inode orphan_finalize_of_live_inode orphan_deleted_inode_cleanup_batches test_release_fh_with_outcome_orphan_cleanup orphan_cleanup_clears_dirty_writer_stack unlink_without_open_handles_does_not_append
    cargo test --offline -p studiofs-meta --features redis --lib -- inode_sync_evidence stale_local_only_lifecycle_without_overlay attr_only_lifecycle_overlay_does_not_block overlay_visibility_ get_inode_lifecycle_recomputes mark_uploaded_overlay_rebuilds zeroio_unlink_open_handle_marks_unpublished_epoch_deleted_before_publish redb_engine::tests::test_acl_ acknowledged_self_removals_retire_xattr_tombstones path_snapshot publish_regular_file_overlay outbound_ack_snapshot zeroio_delete_before_publish orphan_guard_ orphan_finalization_uses_exact_merged_ownership rename_retains_final_displaced_inode rename_retained_displaced_inode replay_rename_page_reconciles_displaced_inode foreign_rename_preserves_displaced_open_or_dirty_inode deferred_orphan_sweep_batch_wraps

All 110 VFS, 39 metadata and four cache tests passed. Comparing test names
with the earlier logs confirmed all 129 prior controls ran successfully.
The release regression holds the file session until after handle removal
and arms the waiter before the guarded commit. Additional cases keep uploaded
cleanup and published epochs subject to their original obligations.

Seventh revision records the two review findings and their regression evidence.

## Uploaded orphan cleanup review on d9b6f5f99

A focused two-object test on the reviewed revision timed out after the final
GC acknowledgement on open unlink and last close. The guarded removal had
erased the lifecycle and deferred-delete rows. No active watch retained the
uploaded object IDs. The first rerun passed both last close and replacement
by rename after the change.

The guard now associates the union of uploaded slice IDs and lifecycle
cleanup IDs with the committed removal only in active watches. The GC worker
checks reachability, pins, grace and the deletion claim. It calls
`remove_pending_deletion` after successful fragment deletion (including
already absent fragments) and any required claim completion. Only a committed
removal of an existing pending marker emits an acknowledgement. The watch
requires a later journal position for every object. This handles out-of-order
notification without inferring success from missing rows, duplicate calls,
or a janitor listing. Captured publication and cursor checks are unchanged.

Each watch limits both required IDs and acknowledged positions to 65,536.
Missing or over-budget proof keeps the barrier pending. The ordinary GC
grace period is one hour and token lifetime is five minutes. A newly queued
object normally outlives the token. Tests drive the actual local post-GC
metadata transaction with synthetic IDs and no live object storage. The
change leaves worker scheduling, persistence, recovery and token policy alone.

    cargo test --offline -p studiofs-vfs --lib -- barrier_vfs_uploaded_orphan_wakes_only_after_last_gc_ack
    cargo test --offline -p studiofs-vfs --lib -- path_status lock_order::tests sync_safety_ writer_stack_lock_order_ trash_ancestor_check writer_stack_detached_completed_block writer_stack_retries_transient_materialization_failure targeted_attribute_invalidation_keeps_unrelated_observation_admissible semantic_invalidation_rejects_inflight_attribute_observation writer_stack_tracks_dirty_bytes writer_stack_inode_reset writer_stack_reassigns_handle writer_stack_finish_cleans_closed process_upload_cancels deleted_upload_cleanup displaced_entry_ unlink_of_open_hardlink_keeps_inode orphan_finalize_of_live_inode orphan_deleted_inode_cleanup_batches test_release_fh_with_outcome_orphan_cleanup orphan_cleanup_clears_dirty_writer_stack unlink_without_open_handles_does_not_append janitor_deletion_queue_ future_dated_pending_deletion_is_not_old_enough
    cargo test --offline -p studiofs-meta --features redis --lib -- inode_sync_evidence stale_local_only_lifecycle_without_overlay attr_only_lifecycle_overlay_does_not_block overlay_visibility_ get_inode_lifecycle_recomputes mark_uploaded_overlay_rebuilds zeroio_unlink_open_handle_marks_unpublished_epoch_deleted_before_publish redb_engine::tests::test_acl_ acknowledged_self_removals_retire_xattr_tombstones path_snapshot publish_regular_file_overlay outbound_ack_snapshot zeroio_delete_before_publish orphan_guard_ orphan_finalization_uses_exact_merged_ownership rename_retains_final_displaced_inode rename_retained_displaced_inode replay_rename_page_reconciles_displaced_inode foreign_rename_preserves_displaced_open_or_dirty_inode deferred_orphan_sweep_batch_wraps pending_deletion_scan_propagates_row_read_error_after_first_row test_recover_undo_logs_replays_deferred_delete
    cargo test --offline -p studiofs-cache --lib -- local_backend_object_stats snapshot_pending_for_ino has_pending_for_ino
    cargo check --offline -p studiofs-cache -p studiofs-meta -p studiofs-vfs
    cargo clippy --offline -p studiofs-cache -p studiofs-meta -p studiofs-vfs --all-targets --features studiofs-meta/redis -- -D warnings
    cargo fmt --all -- --check
    git diff --check

All 116 VFS, 44 metadata and four cache tests passed. Comparing test names
confirmed all 153 earlier controls ran, including the synthetic PostgreSQL
and Redis OSS tests. Check, strict all-target Clippy, formatting and diff
checks passed. No live services or mounted scenarios were used.

Eighth revision records the guarded orphan GC acknowledgement regression.

## Cleanup budget review on 7f4702405

Two watch-level tests reproduced the warnings with synthetic integer IDs.
An unrelated removal during capture could leave no budget for a later
captured removal. A full map of unrelated GC acknowledgements could lose
a captured acknowledgement. Both failures kept the barrier pending. The
worker processes at most 1,000 pending objects per ten-minute cycle, so
65,536 acknowledgements during an ordinary five-minute token are unlikely.
One large concurrent removal can consume the early budget during a walk.

    cargo test --offline -p studiofs-meta --features redis --lib -- path_snapshot_cleanup_budget

Both regressions passed on the first fix. A further test exposed a packed
object whose first owner fell out of scope before the captured owner's
removal notification arrived. Its early acknowledgement now stays available
in the rolling buffer. All four budget tests passed in the metadata rerun.

The watch reserves temporary positions while walking. Sealing and receipt
delivery share a per-watch mutex. Sealing rebuilds reservations using only
eligible removal receipts and carries over already observed positions.
The 65,536 required-ID limit still applies to whole lists. An incomplete
early buffer rejects the capture with Capacity. A separate bounded FIFO
holds up to 65,536 distinct IDs for acknowledgements that can arrive before
removal notices. Eviction cannot discard a tracked position. A notice that
arrives after its unmatched acknowledgement has aged out still needs proof.
The ordering check requires a committed acknowledgement later than removal.
There are no changes to the worker, durable records, public APIs or expiry.

Reran the three crate test commands and static checks listed in the eighth
revision. All 116 VFS, 48 metadata and four cache tests passed, including
all 164 prior controls by name. Check, strict all-target Clippy, formatting
and diff checks passed. All data was synthetic. No mounted or live tests ran.

Ninth revision records the two bounded receipt fixes and four regressions.
