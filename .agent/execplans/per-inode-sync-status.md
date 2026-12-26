# Observe publication and payload bytes for one mounted inode

Maintain this living plan under .agent/PLANS.md. It covers SFS-1097 and SFS-1098 only.

## Purpose / Big Picture

A caller of StudioVfs should be able to ask whether one file has reached shared storage and how many bytes are local or pending without changing that file or contacting a service. Exercise this with ordinary Rust tests that use a temporary local database and cache.

## Progress

- [x] 2026-12-26 14:13 UTC. Verified clean foundation 9726a8f, read both issues and accepted ADR 0016, traced local writer, cache and publication ownership. Baseline lock tests passed.
- [x] 2026-12-26 14:21 UTC. Nine initial classifier failures and one missing metadata observation reproduced. Classifier and metadata tests now pass.
- [x] 2026-12-26 14:22 UTC. Four byte tests and one cache test failed, then passed.
- [x] 2026-12-26 14:28 UTC. Reproduced and fixed mixed-state overcounting, unsupported zero during handoff and degraded worker confirmation. Verified with 48 VFS tests, eight metadata tests and four cache tests.
- [x] 2026-12-26 14:30 UTC. Preserved existing lifecycle read ordering, added sparse overlay coverage and inspected all staged changes for local delivery.
- [x] 2026-12-26 14:56 UTC. Reproduced the five review findings on 6f6d2d2c with six VFS and two shared metadata assertion failures.
- [x] 2026-12-26 15:06 UTC. Passed 63 VFS tests including 28 path status tests, 16 metadata tests, check, strict all-target Clippy and formatting. Both public observation signatures are unchanged.

## Surprises & Discoveries

The current tables can mirror base rows. Only divergent rows and tombstones are metadata work. Local graph publication sets committed epochs before the ready attribute reaches the shared base. The object statistics method folds index errors into misses.

## Decision Log

2026-12-26, Codex. Use the existing reverse name indexes and attribute prefixes in one local read transaction. Forward this capability through the common replication engine used by both shared backends. Resolve optional object sets in that transaction so state-only queries need no cache reads and byte queries see the same lifecycle and graph. Use checked object statistics to distinguish absence from errors. Treat uncertain counts as absent.

## Outcomes & Retrospective

The two VFS observations are local and synchronous. Shared acknowledgement of the finalized epoch is checked against the applied base attribute. During the gap after the graph flip, an exact nonempty payload delta cannot be recovered from the merged graph. Return an unknown amount until acknowledged. A metadata-only change can have zero pending payload bytes.

All fixtures use local synthetic data. The VFS publication case applies finalized events to the base and supplies a shared generation to the observation. The metadata test exercises forwarding of a real journal generation through the shared engine and read-only wrapper. This does not test mounted I/O or live controller and S3 behavior.

## Context and Orientation

An inode is the numeric identity of a file, directory or link. In crates/studiofs-meta/src/redb_engine/inodes.rs the lifecycle compares local and finalized content versions. The base inode table holds the last applied shared attributes. The VFS owns still newer data in crates/studiofs-vfs/src/local_dirty.rs and src/vfs/writer_stack.rs. Queue entries carry object identifiers, sometimes without lengths. The local index in crates/studiofs-cache/src/runtime.rs knows whole physical payload lengths.

## Plan of Work

First add tests in crates/studiofs-vfs/src/vfs/path_status/tests.rs and a fail-closed API in path_status.rs. Add the metadata observation to MetaInodes in crates/studiofs-meta/src/engine.rs, implement it in redb and forward through the shared, read-only and VFS adapters. Classify single-lock samples with failure and pending evidence first. Exercise the classifier while a writer waits for its session.

Then exercise actual cached fragments, eviction, upload and publication. Add a checked index lookup and combine writer bytes, local dirty objects, queued uploads and unpublished graph references by object identity. Resolve only stored spans of this inode and count each resident object once.

## Concrete Steps

From the root use CARGO_PROFILE_DEV_DEBUG=0, CARGO_INCREMENTAL=0 and CARGO_BUILD_JOBS=8. Run cargo test --offline -p studiofs-vfs --lib path_status before and after implementation, then focused cache and metadata tests. Run cargo check and cargo clippy with -p studiofs-meta -p studiofs-cache -p studiofs-vfs and give Clippy --all-targets -- -D warnings. Run cargo fmt --all -- --check and git diff --check.

## Validation and Acceptance

Observe actual assertion failures before implementing each milestone. Expect the clean shared case alone to confirm publication, with drafts, failed uploads, metadata edits and missing evidence distinguished. Check a packed payload counts in full and stays pending through upload. Require all selected tests to run and pass.

## Idempotence and Recovery

Repeat tests with fresh temporary fixtures under target. Keep the same build directory. No live services, migrations, pushes or mounted scenarios are involved.

## Artifacts and Notes

The baseline command cargo test --offline -p studiofs-vfs --lib lock_order::tests reported 15 passed.

## Interfaces and Dependencies

StudioVfs exposes synchronous inode_sync_status and inode_byte_counts observations. Serialize the four states, existing reason names and object granularity with serde. No new persisted index or protocol.

Initial plan recorded after inspecting the publication path to distinguish local finalization from applied shared attributes.

Updated after the first green run. Thirteen VFS cases, one metadata case and two cache controls passed. Check mixed published and uploading slices because the source tier alone does not establish publication state.


Final revision records the additional checks and the publication gap discovered in testing. A mixed overlay initially reported 8 pending bytes instead of 4. A dirty attribute without a measurable payload reported 0. A degraded local worker could confirm a clean inode. The publication fixture also needed to dequeue the finalizer ticket before simulating the worker. The focused commands below exercise the fixes and controls.

    cargo test --offline -p studiofs-vfs --lib -- path_status lock_order::tests sync_safety_ writer_stack_lock_order_
    cargo test --offline -p studiofs-meta --lib -- inode_sync_evidence overlay_visibility_ get_inode_lifecycle_recomputes mark_uploaded_overlay_rebuilds read_only_wrapper_preserves_pg_outbound_ack_snapshot
    cargo test --offline -p studiofs-cache --lib -- local_backend_object_stats snapshot_pending_for_ino has_pending_for_ino
    cargo check --offline -p studiofs-cache -p studiofs-meta -p studiofs-vfs
    cargo clippy --offline -p studiofs-cache -p studiofs-meta -p studiofs-vfs --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --cached --check

The final focused run passed 49 VFS tests including 19 path status tests, eight metadata tests and four cache tests. The sparse fixture uses a 1 TiB logical size with two base objects and a replacement overlay. Only the replacement and the untouched base object contribute to residency.

## Review follow-up on 6f6d2d2c

The first focused runs reproduced two metadata failures (9 passed) and six VFS failures (52 passed). The serving snapshot had epoch 2 while the recovery row still had epoch 1. Another restored Ready attribute inherited PublishReady. ACL changes and removals could both report synced. A trash root was tracked, unresolved ancestry could report synced, and a growing draft and a detached writer reported unsupported counts of 0 and 4.

Use the local read transaction for the lifecycle calculation and inode-prefixed ACL comparison. Keep terminal deletion records and the recovery API intact. Confirm trash ancestry with the existing bounded walk and check live names for hard links. A live name outside trash keeps the inode tracked. Unresolved ancestry cannot certify exclusion or sync. Require both visible and stored draft attributes for the empty draft exception.

A separate drain test observed an unchanged writer byte count after different pages arrived. The first fix passed 59 tests, then two additional controls failed (26 passed). A volume activity counter invalidated an unrelated file and missed a drain that started and ended at zero. Bracket the sample with the existing inode observation token, recheck the writer after counting, and return unknown during detached materialization. No file session, extra index or remote operation is needed.

    cargo test --offline -p studiofs-vfs --lib -- path_status lock_order::tests sync_safety_ writer_stack_lock_order_ trash_ancestor_check writer_stack_detached_completed_block writer_stack_retries_transient_materialization_failure targeted_attribute_invalidation_keeps_unrelated_observation_admissible semantic_invalidation_rejects_inflight_attribute_observation
    cargo test --offline -p studiofs-meta --lib -- inode_sync_evidence stale_local_only_lifecycle_without_overlay attr_only_lifecycle_overlay_does_not_block overlay_visibility_ get_inode_lifecycle_recomputes mark_uploaded_overlay_rebuilds read_only_wrapper_preserves_pg_outbound_ack_snapshot zeroio_delete_before_publish_persists_tombstone_lifecycle zeroio_unlink_open_handle_marks_unpublished_epoch_deleted_before_publish redb_engine::tests::test_acl_ acknowledged_self_removals_retire_xattr_tombstones
    cargo check --offline -p studiofs-meta -p studiofs-vfs
    cargo clippy --offline -p studiofs-meta -p studiofs-vfs --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check
    git diff --cached --check
