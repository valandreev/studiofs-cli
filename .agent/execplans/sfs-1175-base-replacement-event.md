```md
# Let a losing retained restore replace peers' sparse file graphs (SFS-1175)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It is maintained in accordance with `.agent/PLANS.md` at the repository root.


## Purpose / Big Picture

StudioFS replicates a regular file's published contents as a "base graph": per 4 MiB chunk, a list of slices that point at payload objects. A peer publishes it with the event `PublishRegularFileBaseSlices` (wire tag 8). On replay, a receiver decides whether the publication is complete or partial. It is partial when its payload-bearing slices do not cover the committed file extent. Tombstones (slices without payload) do not count as coverage. A partial publication is merged: the receiver keeps its own data wherever the publication has a hole. This is intended, because separate batches can publish disjoint ranges of one file.

The losing peer of a retained-restore race (PR #1153) rebases its accepted write above the winner's epoch. If its file is sparse and the winner has data in that hole, the loser masks the hole locally with tombstones, so it reads correctly. When it publishes, the winner merges the publication as partial and keeps its own data, so the peers diverge. After this change, the loser's rebased publication uses a new event, `ReplaceRegularFileBaseSlices` (wire tag 23), and every peer that applies it reads exactly the loser's bytes, holes included. You can see it working in the PostgreSQL test `retained_losing_restore_later_generation_write_survives_replay_before_flush`. With tag 23 active, both peers now report the same object ids for the sparse cases.


## Progress

- [x] (2026-12-10) Codec: tag 23, PG kind `replace_regular_file_base_slices`, capability `event.replace_regular_file_base_slices.v1`, escaped golden fixture.
- [x] (2026-12-10) Every match on `PublishRegularFileBaseSlices` handles the new variant identically, except partial classification.
- [x] (2026-12-10) Producer: local marker table `PENDING_BASE_REPLACEMENT_TABLE` (`u64 -> u64`) set to `0` by the losing rebase, bound to the authored tag-8 journal event's `seq` in `payload_objects.rs`, and cleared on ack, `!preserve_local_state` snapshot import, and inode discard.
- [x] (2026-12-10) Coordinator upgrades only the seq-bound tag-8 record to tag 23 when the session policy's `read` set includes `CAP_EVENT_REPLACE_BASE_SLICES_V1` (no tag 23 ever stored in the local redb journal).
- [x] (2026-12-10) Unit tests (codec, producer seq-binding & upgrade, same-cache 0.2.6 rollback decodability, marker cleanup, compat evaluator, reachability, apply unprotected and protected) pass.
- [x] (2026-12-10) PostgreSQL lifecycle test extended. It compiles. It could not run here because the local PostgreSQL service was down.
- [x] (2026-12-10) `docs/persisted-format-compatibility.md` §2 and §5 document `pending_base_replacement`, tag 23, and the two-step rollback (`Required -> Compatible -> Available` plus checkpoint).
- [x] (2026-12-10) Self-batch ack (`matching_local_prefix_omitting`) matches `PublishRegularFileBaseSlices` and `ReplaceRegularFileBaseSlices` with equal `(ino, chunk_slices)`.
- [x] (2026-12-10) Base apply (`apply_events_to_base_in_txn`, `retained::apply_batch`) decides `partial` per event so a `ReplaceRegularFileBaseSlices` in the same batch as a partial `PublishRegularFileBaseSlices` still replaces.
- [x] (2026-12-10, round 2) Ack prunes markers inside the cursor write transaction (`persist_flushed_and_clear_base_replacements`). It opens no write transaction when no marker applies. `pg_pending_deletion_batch_applies_locally_in_one_transaction` passes again (it was 4 write transactions, now 2).
- [x] (2026-12-10, round 2) Producer test sends an unmarked ordinary publish of the same inode in the same request, and asserts the exact ordered kinds `[replace, publish]` with tag 23 only on the bound record. The marker is cleared through `write_replay_position_in_txn`, the replay cursor path. Mutating that prune call makes the test fail.
- [x] (2026-12-10, round 2) New `base_replacement_retry_deduplicated_after_activation_stays_tag8_and_clears_marker` covers the accepted activation/retry limitation (see Decision Log). The batch carries the retained receipt xattr, because only that batch is digest-bearing.
- [x] (2026-12-10, round 2) `base_replacement_marker_clears_through_journal_ack_cursor_advance` drives the journal's production ack (`LocalJournal::complete_local_event_ranges`). It covers the cursor-advance prune, which the replay test does not reach. Mutating that prune makes it fail.
- [ ] PostgreSQL lifecycle run (`retained_losing_restore_later_generation_write_survives_replay_before_flush`) is still environment-gated; see Outcomes.


## Surprises & Discoveries

- Observation: the base merge already replaces the whole graph for a complete publication. `RedbMetaEngine::merge_regular_file_base_publish_in_txn` clears the base rows unless the inode is in the preserve set. So "replace" only needs the event never to be classified as partial. No new merge code was needed.
  Evidence: `crates/studiofs-meta/src/redb_engine/chunk_state.rs`, the `!preserve_current_tombstoned_ranges` branch.
- Observation: the rebase does not author the publication itself. It writes overlay slices and sets the file to `Updating`, and the ordinary publisher later authors the base event in `publish_regular_file_overlay_to_base_if_matches_in_txn`. A durable marker therefore has to carry the intent from the rebase to the publisher.
- Observation: `replace_regular_file_base_slices` and `publish_regular_file_base_slices` both have 32 characters. The tag 8 fallback changes only byte 8 of the envelope, so batch size accounting stays valid after re-encoding.
- Observation (round 2): the ack path opened three write transactions per acknowledgement (cursor counter, unconditional marker prune, and marker clear whenever ranges were non-empty). That broke the one-acknowledgement transaction budget in `pg_pending_deletion_batch_applies_locally_in_one_transaction`. The marker prune now lives in the cursor transaction, and it opens nothing when no marker applies.
  Evidence: the failing assertion was `left: 4, right: 2` before the change, and the test passes after it.
- Observation (round 2): the retained-publication digest is computed only for batches that carry a `SetXattr` with `RETAINED_RECEIPT_XATTR` (`batching.rs::publication_digest`). Plain publications are never deduplicated by digest, so the activation/retry limitation applies only to retained-receipt publications.
- Observation: capabilities in the `event.` namespace are never ignorable by the compat evaluator. Moving the feature to `compatible` (cutover `migrate`) already refuses 0.2.5 and 0.2.6 readers, not only `activate`.


## Decision Log

- Decision: Replace behaves exactly like Publish everywhere, including the protected-base checks (`protected_base_range_preserve_inodes_in_txn`, coverage helpers, aux filters). The one exception is `RemoteApplyCoordinator::partial_regular_file_publish_inodes`, which never lists it.
  Rationale: this keeps the protected-base path and the overlay-conflict protection unchanged, so newer local authority state survives. Short-circuiting coverage to "complete" would have let a Replace overrule a protected newer local graph.
  Date/Author: 2026-12-10, implementation agent.
- Decision: carry the rebase's intent in a local-only optional redb table `pending_base_replacement` (`TableDefinition<u64, u64>`, inode to bound journal event sequence). The rebase inserts `(ino, 0)` in its transaction; `publish_regular_file_overlay_to_base_if_matches_in_txn` always appends tag 8 (`PublishRegularFileBaseSlices`) to the local journal and binds `0 -> seq_id`. The table is cleared once `seq_id` is acknowledged, on `!preserve_local_state` snapshot import, and on inode discard (`remove_inode_overlay_in_txn` / `remove_inode_lifecycle_in_txn`).
  Rationale: tag 23 must never sit in the local redb journal while the capability is inactive, because reopening the same cache with 0.2.5/0.2.6 before publication would fail to decode tag 23 and block reconnect publication. 0.2.5/0.2.6 binaries ignore the optional table and publish tag 8. Binding to `seq_id` ensures a stale row can never match a later ordinary publication of the same inode.
  Date/Author: 2026-12-10, implementation agent (updated in PR #1154 fix round).
- Decision: the protocol choice happens at publication time, in `publish_projected_event_batches_via_port`, on every attempt. `batches_for_protocol` upgrades only the seq-bound tag-8 record to tag 23 when the session policy's `read` set holds `CAP_EVENT_REPLACE_BASE_SLICES_V1`, and otherwise keeps tag 8.
  Rationale: a policy can change between authoring and publication, and retries re-choose per attempt while keeping `retained_publication_digest` stable (computed from the tag-8 events) and batch byte accounting valid.
  Date/Author: 2026-12-10, implementation agent (updated in PR #1154 fix round).
- Decision (round 2): one write transaction for the cursor and the marker prune. `persist_flushed_and_clear_base_replacements` replaces the standalone `prune_acknowledged_base_replacements_before` and `clear_base_replacements_in_ranges` helpers. It reads the marker table first and opens a write transaction only when a marker applies or the cursor advances.
  Rationale: acknowledgement cost stays at the existing budget, and a stale marker can never survive an acknowledged bound sequence.
  Date/Author: 2026-12-10, implementation agent (PR #1154 round 2).
- Decision (round 2): accept the activation/retry limitation documented in `docs/persisted-format-compatibility.md` §5. No protocol change. The owner decided this.
  Rationale: the retry is deduplicated against the tag 8 receipt. The marker clears through the normal acknowledgement, and the replacement degrades to the pre-activation partial merge, the same as an inactive volume.
  Date/Author: 2026-12-10, repo owner decision relayed to the implementation agent (PR #1154 round 2).
- Decision: retained child-purge span matchers (`retained.rs` case 2 and `batching.rs`) were left matching Publish only.
  Rationale: those spans are authored by the unlink base rollback, which always emits Publish.
  Date/Author: 2026-12-10, implementation agent.


## Outcomes & Retrospective

The divergence is fixed for volumes that activate the capability. On volumes that do not, the rebased publication stays tag 8 and the documented divergence remains, as agreed. The PostgreSQL-backed acceptance test is written, but it has not run in this environment. It must run with `.env` services before the claim is fully proven.


## Context and Orientation

The codec registry lives in `crates/studiofs-meta/src/events.rs`. `EVENT_CODECS` maps each tag to its PostgreSQL kind and to the read capability that every reader must declare before publication may emit the tag. `negotiate_wire_tag` and `ensure_publishable` enforce that against a `VolumeProtocol`, which is the per-volume policy: required `read`, `write` and `maintain` capability sets plus a feature state per capability. Capabilities are named in `crates/studiofs-meta/src/compat.rs`. `ClientCapabilities::for_backend` is what this binary declares, and `VolumeRequirements::baseline_for` is what a new volume requires. Feature cutover (`crates/studiofs-meta/src/volume_protocol.rs`, `build_proposed_protocol`) moves a capability through `available`, `compatible`, `required` and back.

Replay of foreign batches is in `crates/studiofs-meta/src/shared_metadata/replication/remote_apply.rs`, `apply_foreign_batch_in_txn`. It computes `partial_publish_inodes` and the protected set, and passes the union as "preserve" inodes to the redb base apply. The losing rebase is in `crates/studiofs-meta/src/redb_engine/retained.rs` (the branch that calls `mask_foreign_base_chunks`). The publisher that authors base events is `publish_regular_file_overlay_to_base_if_matches_in_txn` in `crates/studiofs-meta/src/redb_engine/payload_objects.rs`. Payload reachability folds base events in `pg_engine/snapshot_reachability.rs` (`fold_published_events`) and `redis_engine/publish.rs` (`fold_inode_objects`).


## Plan of Work

Add the variant and tag 23 to `events.rs`: kind, wire tag, primary inode, encoding (same tuple as tag 8), decoding, and `MetaEvent::for_protocol`. Add `CAP_EVENT_REPLACE_BASE_SLICES_V1` to `compat.rs` and to the client read set, but not to any baseline requirement. Add `| ReplaceRegularFileBaseSlices` beside every pattern on Publish in the crate, except partial classification and the purge spans. Add the marker table in `redb_engine/layout.rs`, insert it in the rebase, and consume it in the publisher. In `shared_metadata/replication/coordinator.rs`, map each batch through `batches_for_protocol` before negotiation.


## Concrete Steps

From the repository root, with `CARGO_TARGET_DIR` as configured locally:

    cargo test -p studiofs-meta --lib base_replacement
    cargo test -p studiofs-meta --lib sparse_ready
    cargo test -p studiofs-meta --lib events::
    cargo test -p studiofs-meta --lib compat::
    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo clippy -p studiofs-meta --all-targets --features redis -- -D warnings

With `STUDIOFS_TEST_PG_DSN` from `.env` and the PostgreSQL service running:

    cargo test -p studiofs-meta --lib -- --ignored --exact pg_engine::tests::lifecycle::retained_losing_restore_later_generation_write_survives_replay_before_flush


## Validation and Acceptance

`base_replacement_over_peer_data_in_hole_reads_exactly_publisher_content` applies a tag 23 batch over a peer with data in the publisher's hole, and the peer then reads only the publisher's object. Its counterpart `sparse_ready_foreign_publish_preserves_disjoint_base_ranges_when_not_complete` is unchanged and still keeps the peer's tail under tag 8. `protected_base_replacement_preserves_newer_local_payload` shows that the protected merge still keeps newer local state. `base_replacement_publishes_as_tag8_until_its_capability_is_read_required` and `compat_base_replacement_capability_fences_only_activated_volumes` cover the 0.(N-1) behavior. The lifecycle test asserts cross-peer bytes for sparse files with tag 23 active, and it asserts which kind PostgreSQL stored in each case.


## Idempotence and Recovery

The marker row is removed in the same transaction that authors the publication. If that transaction aborts, the row stays and the next attempt authors Replace again. A marker for an inode that is removed before publication is not consumed. Even if that inode number were allocated again, the stale row would only make the new file's next publication a replacement. That publication already carries the publisher's whole resolved graph, and a new file has no older peer data to protect.


## Artifacts and Notes

Golden fixture for `ReplaceRegularFileBaseSlices { ino: 21, chunk_slices: sample_slices() }`:

    SFS-EVT \x01 \x17 \x15\x01\x03\x01\x04\x05\x06\x07\x01\x08\x00\x09\x02\x00


## Interfaces and Dependencies

    // crates/studiofs-meta/src/events.rs
    MetaEvent::ReplaceRegularFileBaseSlices { ino: u64, chunk_slices: Vec<(ChunkId, Vec<SliceRecord>)> }
    impl MetaEvent { pub(crate) fn base_slices(&self) -> Option<(u64, &[(ChunkId, Vec<SliceRecord>)])> }
    // crates/studiofs-meta/src/compat.rs
    pub const CAP_EVENT_REPLACE_BASE_SLICES_V1: &str = "event.replace_regular_file_base_slices.v1";
    // crates/studiofs-meta/src/redb_engine/layout.rs
    pub(super) const PENDING_BASE_REPLACEMENT_TABLE: TableDefinition<u64, u64>;


Revision note (2026-12-10): initial plan written together with the implementation. The PostgreSQL run is recorded as environment-gated.
```
