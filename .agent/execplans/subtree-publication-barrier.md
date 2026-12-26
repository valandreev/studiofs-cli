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
- [ ] Rebase on the independently verified correction to SFS-1097/1098 and repeat the checks before integrated review.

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

## File scope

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
