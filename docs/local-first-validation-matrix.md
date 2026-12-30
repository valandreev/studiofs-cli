# Canonical Local-First Validation Matrix

This document is the validation entrypoint for the canonical mounted-IO
contract.

Use it together with the canonical contract in
[docs/local-first-rust-contract.md](./local-first-rust-contract.md).
The goal is one obvious place to verify:

- local writer/cache gates that do not require live
  PostgreSQL or S3
- local-offline replay and durability gates
- infra-backed distributed visibility and lock-lease gates
- platform bridge smoke checks when callback sequencing changes

This is the focused StudioFS contract matrix that should be consulted before
data-plane, semantics, or performance work.

## PostgreSQL Sync Contract

The canonical PostgreSQL lifecycle contract is
[docs/pg-sync-contract.md](./pg-sync-contract.md). Its portable documentation
gate ensures that local serving readiness, remote catch-up, and read/write
authority remain separate, and that checkpoint-first bootstrap, bounded
replay, frozen targets, finite-history recovery, and local-only destruction are
not described ambiguously:

```powershell
cargo test -p studiofs --test architecture_vocabulary_test pg_sync_contract_contains_required_invariants -- --nocapture
cargo test -p studiofs --test architecture_vocabulary_test related_docs_link_to_canonical_pg_sync_contract -- --nocapture
cargo test -p studiofs --test architecture_vocabulary_test configuration_docs_describe_pg_sync_checkpoint_bootstrap -- --nocapture
cargo test -p studiofs --test architecture_vocabulary_test active_docs_drop_superseded_pg_startup_wording -- --nocapture
```

Runtime PostgreSQL and mounted validation is intentionally assigned to the
follow-up implementation issues named in the contract.

## How To Use This Matrix

1. Start with the fast/local rows that match the contract rule you changed.
2. Add the local-offline rows when the change touches queued uploads, replay,
   or S3-unavailable behavior.
3. Add the infra-backed rows when the change touches PostgreSQL, peer
   visibility, shared lock leases, or remote apply.
4. Run the platform bridge matrix when callback sequencing or mounted I/O
   behavior changed.
5. After the targeted matrix passes, ask an operator to run the broader
   workspace commands from [docs/tests.md](./tests.md) when the change is wider
   than the focused contract surface.

Ignored tests in this matrix should be run with `--test-threads=1` when they
require live PostgreSQL, S3, or real mount drivers.

## Local Writer / Cache Contract Matrix

Some rows intentionally mix `studiofs-vfs` integration tests from
`--test vfs_test` with fast unit tests from `src/`. Integration-test commands
use `--test vfs_test`; library unit-test commands run as plain
`cargo test -p <crate> <filter>`.

Allocator checks retain the historical `id_reservation_` test prefix because the
ID allocation contract defines the stable filters implemented by allocator validation.

| Scenario | Contract focus | Primary checks | Focused commands |
|---|---|---|---|
| Accepted writes during deferred create | A pending create cannot hide the newest accepted size or bytes from getattr, path lookup, directory listing, or a read-only reopen; direct slice commits and synchronous attribute changes must follow create settlement; clean WinFSP flush assertions wait for the actual clean inode state | `deferred_namespace_first_write_marks_dirty_attr_uploading`; `pending_slice_commit_waits_for_deferred_create`; `deferred_namespace_sync_setattr_preserves_file_and_directory_attrs`; `winfsp_mount_write_read_unmount_smoke`; `winfsp_mount_callback_flush_and_cleanup_observability_smoke` | `cargo test -p studiofs-vfs --lib -- --nocapture deferred_namespace_ pending_slice_commit_waits_for_deferred_create`<br>`cargo test -p studiofs-winfsp --test mount_sanity -- --ignored --nocapture --test-threads=1 winfsp_mount_write_read_unmount_smoke winfsp_mount_callback_flush_and_cleanup_observability_smoke` (native Windows, WinFSP and mount test environment required) |
| Unwritten deferred create reads | Opening an unwritten create whose deferred create is still queued must not treat its admitted attributes as published metadata, so a reopen reads it as empty instead of `ENOENT`; release persists the retained dirty attr only after the create commits | `deferred_create_without_writes_reads_empty_before_commit`; `mounted_eof_copy_range_destination_is_immediately_readable` | `cargo test -p studiofs-vfs --lib deferred_create_without_writes_reads_empty_before_commit`<br>`cargo test -p studiofs-linux-fuse --lib mounted_eof_copy_range -- --ignored` (requires `/dev/fuse` and `fusermount3`; mounted xfstests generic/431 is a separate gate) |
| Local redb ownership and CLI inspection | A second writer and a reader cannot open a writer-owned cache. redb 4.4.0 and 5.0.1 exclude each other's writers. An incompatible lock generation refuses read-only inspection and writable fallback. Probe failures preserve existing bytes. An interrupted writer requires repair before inspection. A clean close permits immediate reopen and multiple snapshot readers. | `redb_access_` in metadata, payload-index and process-level CLI tests, plus `shutdown_owns_epoch_retry_before_reopening_local_stores` for VFS shutdown | [Native release ownership checks](tests.md#local-redb-ownership) |
| Lock-order guard thread affinity | `LockOrderGuard` remains `!Send` and `!Sync` for thread-local tracking | Two `compile_fail` doctests plus a passing usage example that verifies the public guard export; CI fails unless the filter lists exactly three doctests | `cargo test -p studiofs-vfs --doc lock_order` |
| Writer and shutdown lock ordering | The validator observes real shutdown, namespace, writer shard/handle shard, and per-file guards; writer subtiers reject file-before-shard inversion, and dirty-writer snapshots release each shard before reading file state | `shutdown_phase_lock_order_tracks_real_phase_and_namespace_guards`; `shutdown_phase_lock_order_rejects_namespace_before_claim`; `writer_stack_lock_order_tracks_real_writer_and_namespace_guards`; `writer_stack_lock_order_rejects_namespace_before_visible_len_shard_lookup`; `writer_stack_lock_order_rejects_namespace_before_file`; `writer_stack_lock_order_rejects_file_before_shard`; `writer_stack_lock_order_rejects_namespace_before_handle_shard`; `shutdown_phase_lock_order_rejects_writer_shard_before_claim`; `snapshot_dirty_inodes_by_bytes_orders_largest_first` | `cargo test -p studiofs-vfs --lib lock_order -- --nocapture`<br>`cargo test -p studiofs-vfs --lib snapshot_dirty_inodes_by_bytes_orders_largest_first -- --nocapture`<br>`cargo test --release -p studiofs-vfs --lib lock_order -- --nocapture` |
| Writer lock subtier nesting | Only inode-shard -> per-file nesting is permitted; handle and inode shards cannot nest with each other or themselves, and unranked `LocalDirty` mutexes keep equal-tier compatibility | `writer_stack_lock_order_tracks_real_writer_and_namespace_guards`; `writer_stack_lock_order_rejects_file_before_shard`; `writer_stack_lock_order_rejects_file_before_handle_shard`; `writer_stack_lock_order_rejects_handle_before_inode_shard`; `writer_stack_lock_order_rejects_inode_before_handle_shard`; `writer_stack_lock_order_rejects_multiple_inode_shards`; `test_unranked_local_dirty_guards_keep_equal_tier_compatibility`; `test_writer_subtier_nesting_only_allows_inode_shard_then_file`; `test_writer_subtier_out_of_order_release_reports_subtiers` | `cargo test -p studiofs-vfs --lib writer_stack_lock_order -- --nocapture`<br>`cargo test -p studiofs-vfs --lib lock_order -- --nocapture` |
| Accepted write durability boundaries | Same-mount reads use active writer state before the local durability boundary; `flush`, `fsync`, last-handle release, and graceful shutdown move accepted bytes into locally durable slices/cache without making them remote-ready; a read-only handle's flush neither waits for nor races an earlier writer's deferred release | `local_boundary_write_is_visible_from_writer_state_before_local_durability_boundary`; `read_after_writer_close_does_not_wait_for_deferred_release_materialization`; `read_only_flush_does_not_wait_for_deferred_release_materialization`; `local_boundary_flush_materializes_local_slice_boundary_without_remote_visibility`; `local_boundary_fsync_persists_local_state_without_remote_visibility`; `local_boundary_last_handle_release_drains_local_durability_boundary`; `local_first_shutdown_reports_and_recovers_memory_only_writer_state` | `cargo test -p studiofs-vfs local_boundary_ -- --nocapture`<br>`cargo test -p studiofs-vfs read_after_writer_close_does_not_wait_for_deferred_release_materialization -- --nocapture`<br>`cargo test -p studiofs-vfs read_only_flush_does_not_wait_for_deferred_release_materialization -- --nocapture`<br>`cargo test -p studiofs-vfs local_first_shutdown_reports_and_recovers_memory_only_writer_state -- --nocapture` |
| Explicit `flush` and last-handle release barriers | `flush` and last-handle release freeze/finish required writer slices through cached-store staging without pulling PG/S3 into the foreground | `flush_fh_enforces_strict_local_durability_in_single_mode`; `release_fh_enforces_strict_local_durability_on_last_handle`; `test_release_fh_with_outcome_reports_clean_skip_after_explicit_flush` | `cargo test -p studiofs-vfs flush_fh_enforces_strict_local_durability_in_single_mode -- --nocapture`<br>`cargo test -p studiofs-vfs release_fh_enforces_strict_local_durability_on_last_handle -- --nocapture`<br>`cargo test -p studiofs-vfs test_release_fh_with_outcome_reports_clean_skip_after_explicit_flush -- --nocapture` |
| Open-unlinked inode after a metadata miss | A missing inode evicts cached attributes while open handles and outstanding last releases retain pending data and orphan cleanup ownership. Final release clears live extents and retires its ownership before waking deferred waiters. | `stale_cleanup_resumes_after_deferred_last_release`, `stale_metadata_preserves_open_orphan_until_last_release`, `stale_metadata_preserves_orphan_while_last_release_waits_for_read`, `stale_cleanup_waits_for_overlapping_last_releases` | `cargo test -p studiofs-vfs --lib -- stale_metadata_preserves_ stale_cleanup_ clears_stale_runtime_state_when_inode_is_missing` |
| Deferred release barrier completion | A deferred last-handle release, including open-unlink orphan cleanup, joins the deferred materializer before taking its Release session and never waits for one inside it; a materializer scheduled by a reopened writer queues behind the release, so the barrier always clears and a later writable `flush` gets its reply | `deferred_release_does_not_deadlock_with_materializer_queued_behind_its_session`; `deferred_orphan_release_does_not_deadlock_with_materializer_queued_behind_its_session` | `cargo test -p studiofs-vfs --lib release_does_not_deadlock_with_materializer_queued_behind_its_session -- --nocapture` |
| Write-through write and queued materializer | A `Strict`/`WriteThrough` write joins the deferred materializer only after dropping its `Write` session and then runs the durability pass under an `Fsync` session; a release holding the materialize gate while queued behind the write, with a materializer parked behind that release, cannot deadlock the write or leave the release barrier set | `write_through_write_does_not_deadlock_with_queued_release_and_materializer`; `write_through_deferred_write_does_not_deadlock_with_queued_release_and_materializer` | `cargo test -p studiofs-vfs --lib write_does_not_deadlock_with_queued_release_and_materializer -- --nocapture` |
| `fsync` as the strict caller-requested local crash-safe boundary | `fsync` must persist current local state without implying remote publication | `strict_local_sync_flushes_pending_group_commit_bytes`; `test_fsync_with_outcome_materializes_pending_inode_dirty_state`; `test_fsync_with_outcome_reports_writer_stack_file_data_barrier` | `cargo test -p studiofs-vfs strict_local_sync_flushes_pending_group_commit_bytes -- --nocapture`<br>`cargo test -p studiofs-vfs test_fsync_with_outcome_materializes_pending_inode_dirty_state -- --nocapture`<br>`cargo test -p studiofs-vfs test_fsync_with_outcome_reports_writer_stack_file_data_barrier -- --nocapture` |
| Known foreign hard locks | peers may open read-only, grandfathered writers may finish, and new conflicting size / namespace mutations must block | `foreign_hard_lock_blocks_new_write_open_but_allows_readonly_open`; `existing_writer_handle_remains_usable_after_foreign_hard_lock_becomes_known`; `foreign_hard_lock_blocks_size_change_setattr_without_handle`; `foreign_hard_lock_blocks_unlink_and_rename` | `cargo test -p studiofs-vfs foreign_hard_lock_blocks_new_write_open_but_allows_readonly_open -- --nocapture`<br>`cargo test -p studiofs-vfs existing_writer_handle_remains_usable_after_foreign_hard_lock_becomes_known -- --nocapture`<br>`cargo test -p studiofs-vfs foreign_hard_lock_blocks_size_change_setattr_without_handle -- --nocapture`<br>`cargo test -p studiofs-vfs foreign_hard_lock_blocks_unlink_and_rename -- --nocapture` |
| PG allocator namespaces and read-only recovery | fresh roots register four distinct inode/payload namespaces across two local roots; bootstrap deletes a retired `next_inode` counter before minting namespaces; a complete pair allocates offline; an untrustworthy or exhausted allocator leaves mutations unavailable while known reads stay available until the engine is reopened | `id_reservation_pg_allocator_two_fresh_roots_receive_four_unique_namespaces`; `id_reservation_pg_allocator_retired_inode_counter_is_removed_during_bootstrap`; `id_reservation_pg_allocator_untrustworthy_state_mints_fresh_pair_online`; `id_reservation_recovery_trusted_state_allocates_offline_after_reopen`; `id_reservation_recovery_untrustworthy_state_is_read_only_offline`; `id_reservation_recovery_final_inode_refill_marks_authority_read_only`; `id_reservation_recovery_final_payload_refill_marks_authority_read_only`; `id_reservation_recovery_overflow_keeps_authority_read_only_until_reopen`; `id_reservation_read_only_allocator_blocks_new_mutations_but_keeps_reads_open` | `cargo test -p studiofs-meta id_reservation_pg_allocator_ -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta id_reservation_recovery_ -- --nocapture`<br>`cargo test -p studiofs-vfs id_reservation_read_only_allocator_ -- --nocapture` |
| Conflicting publications converge | Writers and peers end on the later PostgreSQL publication, regardless of epoch, size, timestamps, or when the writer saw the other publication | `conflicting_publications_converge_on_later_postgresql_write` | `cargo test -p studiofs-meta --lib conflicting_publications_converge` (mounted: `mounted-hotspot-churn-convergence`) |
| Self replay announces restored names | A name that foreign replay hid and self replay restored reaches the mount through entry and directory intents, so lookups and directory snapshots do not stay stale | `self_replay_announces_a_name_that_foreign_replay_hid`, `semantic_invalidation_reveals_a_name_restored_behind_the_mount`, `mounted-hotspot-churn-convergence` |
| Self-publish preserves the local file graph | An older self-publish cannot rewind a newer committed base that has not replayed, or fill truncate tombstones | `stale_self_publish_does_not_fill_truncate_tombstone`; `stale_complete_self_publish_does_not_rewind_newer_local_base`; `stale_same_epoch_self_publish_does_not_rewind_later_append`; `older_self_publish_preserves_later_local_same_epoch_same_size_graph`; `superseded_self_publish_keeps_serving_attr_while_later_publish_is_unreplayed`; `self_publish_without_journal_boundary_preserves_later_local_graph`; `self_publish_without_journal_boundary_still_applies_its_own_graph`; `self_publish_does_not_fill_chunk_removed_by_later_truncate`; `self_publish_does_not_fill_chunk_removed_by_later_truncate_to_zero` | `cargo test -p studiofs-meta --lib self_publish` (mounted compatibility acceptance additionally requires six parallel fsx legs with mmap opt-in and clean-remount content checks) |
| Local-only durability and replay while S3 is unavailable | accepted bytes stay readable locally, queued uploads replay after restart, and reconnect replay keeps only the live state | `flush_with_offline_s3_keeps_data_locally_committed_and_queued`; `offline_s3_does_not_break_local_read_after_write`; `recovery_after_offline_s3_preserves_local_accepted_view`; `repeated_graceful_restarts_during_upload_replay_are_idempotent`; `restart_replays_only_live_pending_extents` | `cargo test -p studiofs-vfs --test vfs_test flush_with_offline_s3_keeps_data_locally_committed_and_queued -- --nocapture`<br>`cargo test -p studiofs-vfs --test vfs_test offline_s3_does_not_break_local_read_after_write -- --nocapture`<br>`cargo test -p studiofs-vfs --test vfs_test recovery_after_offline_s3_preserves_local_accepted_view -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-vfs --test vfs_test repeated_graceful_restarts_during_upload_replay_are_idempotent -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-vfs --test vfs_test restart_replays_only_live_pending_extents -- --nocapture` |
| Startup replay diagnostics | restart recovery status identifies recovered staged bytes, rebuilt upload queue entries, stale pending-upload cancellation, memory-only bytes outside the durability boundary, linked zero-size unpublished draft preservation/ready recovery, and orphan cleanup | `startup_replay_summary_reports_recovered_bytes_and_queued_uploads`; `startup_replay_cancels_ready_inode_stale_pending_upload`; `live_zero_size_unpublished_draft_should_match_linked_inode`; `live_zero_size_unpublished_draft_should_match_hard_linked_inode`; `lost_unpublished_regular_upload_should_not_match_linked_zero_size_inode`; `lost_unpublished_regular_upload_should_not_match_hard_linked_zero_size_inode`; `startup_replay_removes_unreferenced_warm_payloads_and_stage_links`; `startup_replay_removes_orphan_dirty_payloads_and_clears_pending_evictions` | `cargo test -p studiofs-vfs startup_replay_summary_reports_recovered_bytes_and_queued_uploads --lib -- --nocapture`<br>`cargo test -p studiofs-vfs startup_replay_cancels_ready_inode_stale_pending_upload --lib -- --nocapture`<br>`cargo test -p studiofs-vfs live_zero_size_unpublished_draft_should_match_linked_inode --lib -- --nocapture`<br>`cargo test -p studiofs-vfs live_zero_size_unpublished_draft_should_match_hard_linked_inode --lib -- --nocapture`<br>`cargo test -p studiofs-vfs lost_unpublished_regular_upload_should_not_match_linked_zero_size_inode --lib -- --nocapture`<br>`cargo test -p studiofs-vfs lost_unpublished_regular_upload_should_not_match_hard_linked_zero_size_inode --lib -- --nocapture`<br>`cargo test -p studiofs-vfs startup_replay_removes_unreferenced_warm_payloads_and_stage_links --lib -- --nocapture`<br>`cargo test -p studiofs-vfs startup_replay_removes_orphan_dirty_payloads_and_clears_pending_evictions --lib -- --nocapture` |
| Dirty-byte pressure and reporting | writer pages, staged local slices, upload backlog bytes, hard backpressure, and cache pressure remain separately observable without making upload backlog alone stall writes | `upload_stats_report_backlog_bytes_age_retries_active_and_completion_rate`; `opportunistic_deferred_write_rechecks_hard_pressure_without_inline_fallback`; `upload_backlog_does_not_create_local_backpressure_after_write_commit`; `sample_mounted_memory_during_scopes_collection_to_measured_run` | `cargo test -p studiofs-vfs upload_stats_report_backlog_bytes_age_retries_active_and_completion_rate -- --nocapture`<br>`cargo test -p studiofs-vfs opportunistic_deferred_write_rechecks_hard_pressure_without_inline_fallback -- --nocapture`<br>`cargo test -p studiofs-vfs --test vfs_test upload_backlog_does_not_create_local_backpressure_after_write_commit -- --nocapture`<br>`cargo test -p studiofs sample_mounted_memory_during_scopes_collection_to_measured_run -- --nocapture` |
| Publication boundary contract | Uploaded payload presence alone is not peer visibility; publish requires matching epoch and uploaded payload readiness; stale or failed publish attempts leave the visible base graph unchanged; metadata-only apply keeps attrs and graph aligned | `overlay_visibility_publish_requires_all_overlay_payloads_uploaded`; `overlay_visibility_uploaded_payload_does_not_replace_peer_visible_base_before_publish`; `overlay_visibility_partial_publish_preserves_base_tail_and_committed_size`; `overlay_visibility_metadata_only_apply_keeps_attrs_and_file_graph_consistent` | `cargo test -p studiofs-meta overlay_visibility_ -- --nocapture` |
| Unpublished new-file absence | A brand-new regular-file placeholder is not peer-visible state until it has a complete published version; if the writer never publishes, peers converge on absence rather than an empty file | `project_local_batch_hides_brand_new_empty_regular_file_namespace`; `remote_snapshot_hides_brand_new_empty_regular_file_namespace`; `test_pg_foreign_events_do_not_block_local_accepted_reads` | `cargo test -p studiofs-meta project_local_batch_hides_brand_new_empty_regular_file_namespace -- --nocapture`<br>`cargo test -p studiofs-meta remote_snapshot_hides_brand_new_empty_regular_file_namespace -- --nocapture`<br>`cargo test -p studiofs-meta test_pg_foreign_events_do_not_block_local_accepted_reads -- --ignored --nocapture --test-threads=1` |
| Delete-before-publish orphan cleanup | unpublished deletes stay local, and orphaned payload is surfaced for later janitor cleanup instead of becoming peer-visible state | `zeroio_snapshot_reports_delete_before_publish_cleanup_visibility`; `zeroio_delete_before_publish_persists_tombstone_lifecycle` | `cargo test -p studiofs-vfs zeroio_snapshot_reports_delete_before_publish_cleanup_visibility -- --nocapture`<br>`cargo test -p studiofs-meta zeroio_delete_before_publish_persists_tombstone_lifecycle -- --nocapture` |
| Payload upload watermark reporting | A mount reports its payload namespace watermark only from a quiescent bootstrap: once per engine, before any payload ID handout, with an empty local upload ledger; publication is asynchronous and never lowers or blocks replication | `reserved_unbegun_payload_id_blocks_the_watermark`; `pending_local_upload_ledger_entry_blocks_the_watermark`; `quiescent_payload_watermark_captures_reserved_through_below_later_handouts`; `unpublished_payload_watermark_stays_pending_without_stalling_ledger_replay`; ignored PG: `reported_payload_watermark_bounds_cli_janitor_fences` | `cargo test -p studiofs-meta --lib -- payload_watermark reserved_unbegun pending_local_upload_ledger_entry`<br>`cargo test -p studiofs-meta --lib -- --ignored reported_payload_watermark_bounds_cli_janitor_fences` |
| macFUSE open cache policy and background memory sampling | Opens read a lock-free memory snapshot published before callbacks and refreshed by an owned worker; the estimate ignores compressor occupancy; unknown attributes and missing/zero/stale samples select direct I/O, counted as memory direct I/O without clearing the observed generation; panicking samples are contained; teardown stops and joins the worker after reply drain | `concurrent_opens_finish_while_memory_sampling_is_blocked`; `read_only_open_with_sampled_memory_keeps_kernel_io`; `read_only_open_with_missing_attr_and_memory_uses_direct_io`; `read_only_open_without_memory_sample_uses_direct_io`; `memory_direct_io_open_preserves_generation_for_next_fitting_open`; `callback_state_stop_background_work_joins_memory_sampler`; `snapshot_expires_at_ttl`; `reclaimable_bytes_ignore_compressor_occupancy`; `host_memory_reports_nonzero_reclaimable_bytes`; `sample_health_contains_panicking_measurement`; `started_sampler_publishes_before_returning`; `readers_finish_while_sample_is_blocked_and_shutdown_joins_worker`; `dropping_sampler_joins_worker_and_drops_sampling_closure`; `sample_wait_uses_only_the_remaining_interval` | `cargo test -p studiofs-macfuse --lib open_cache_snapshot_tests -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib memory_sampler -- --nocapture` |
| macFUSE event-driven shutdown and deferred-parent symlink waits | Idle signal watchers block without timed wakeups; stop and unmount requests reach only their own watcher while another watcher or a mount-start reset is active; a process signal wakes every watcher; a symlink under a deferred parent releases the blocking pool while waiting, retries after any settle of the parent inode, honors its deadline, and returns `EINTR` on request or reply-drain cancellation | `unmount_request_wakes_its_watcher_while_another_watcher_runs`; `process_signal_wakes_every_disabled_watcher`; `dropped_watcher_detaches_from_unmount_signal`; `closed_private_wake_stream_ends_the_exit_wait_with_an_error`; `symlink_wait_releases_blocking_worker_and_stops_on_reply_drain`; `symlink_retries_when_deferred_parent_commit_notifies_waiter`; `symlink_wait_returns_enoent_at_its_deadline`; `deferred_namespace_progress_wait_returns_when_one_of_several_ops_settles`; `deferred_namespace_progress_observes_settle_before_wait` | `cargo test -p studiofs-macfuse --lib watcher -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib closed_private_wake_stream -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib symlink_ -- --nocapture`<br>`cargo test -p studiofs-vfs --lib deferred_namespace_ -- --nocapture` |
| Linux symlink/link against pending deferred creates | A Linux FUSE symlink under a directory whose deferred create is still queued waits for that create to commit instead of returning `ENOENT`; a hard link waits for pending creates of its source inode and target parent; symlink and link report `EEXIST` for a name whose deferred create is still pending instead of adding a second dentry; the symlink wait ends once the parent create is committed even while later parent updates stay queued, and caller errors fail before waiting | `symlink_under_pending_deferred_dir_waits_for_parent_commit`; `symlink_over_pending_deferred_entry_reports_entry_exists`; `link_of_pending_deferred_file_into_pending_dir_waits_for_commit`; `link_over_pending_deferred_entry_reports_entry_exists`; `symlink_proceeds_once_pending_parent_create_is_committed`; `symlink_after_deferred_parent_rejects_invalid_name_without_waiting` | `cargo test -p studiofs-vfs --lib pending_ -- --nocapture` |
| Xattr changes against pending deferred creates | `setxattr` and `removexattr` settle a pending deferred create before the ctime touch instead of returning `ENOENT`; `XATTR_CREATE`, reads, and listing behave normally afterward; a failed create is reported as that failure; the mutation waits for an active flush session; a dirty attribute carries the committed ctime through release; the runtime stats file rejects xattr changes as access denied | `xattr_mutations_settle_pending_deferred_create`; `xattr_mutations_report_failed_deferred_create`; `xattr_mutations_reject_runtime_stats_file`; `xattr_mutations_wait_for_active_flush_session`; `xattr_ctime_is_visible_through_dirty_attr`; `xattr_mutations_invalidate_cached_attr_ctime` | `cargo test -p studiofs-vfs --lib xattr_`<br>Mounted xfstests generic/037, /093, /097, /337, /377, /403, /486, /611, /618, /728 are a separate gate |
| Directory removal against pending deferred creates | `rmdir` and a rename replacing a directory report `ENOTEMPTY` while an acknowledged child create is pending instead of removing the parent under it, and do not wait for its commit; a trash rename waits for those creates so it deletes the whole tree; a create after a local `rmdir` reports the missing parent; a create whose parent is already gone, as after peer replay, is abandoned with its siblings and dependents while independent operations commit and the mount stays healthy | `rmdir_reports_not_empty_for_pending_deferred_child`; `rename_over_dir_reports_not_empty_for_pending_deferred_child`; `trash_rename_deletes_pending_deferred_child_of_source_tree`; `deferred_create_after_vfs_rmdir_reports_missing_parent`; `deferred_create_under_removed_parent_abandons_only_that_create` | `cargo test -p studiofs-vfs --lib pending_deferred_child -- --nocapture`<br>`cargo test -p studiofs-vfs --lib deferred_create_ -- --nocapture`<br>Mounted xfstests generic/013 is a separate gate |
| Parent attributes after namespace creates | Every create, mkdir, and symlink updates the parent's mtime and ctime, and a mkdir adds one parent link; a deferred create's parent nlink, mtime, and ctime are visible to getattr, lookup, and attribute listings before its batch commits, are counted once after the commit, and stay out of the attributes a parent setattr stores; crash restore still drops a stale published file setup together with its parent update | `create_and_symlink_update_parent_times`; `deferred_creates_update_parent_attr_before_commit`; `parent_setattr_during_deferred_mkdir_counts_the_link_once`; `lookup_and_listing_see_deferred_parent_updates`; `restore_pending_state_does_not_replay_stale_setup_over_published_file` | `cargo test -p studiofs-vfs --lib -- --nocapture create_and_symlink_update_parent_times deferred_creates_update_parent_attr_before_commit parent_setattr_during_deferred_mkdir_counts_the_link_once lookup_and_listing_see_deferred_parent_updates`<br>`cargo test -p studiofs-meta --lib restore_pending_state_does_not_replay_stale_setup_over_published_file -- --nocapture` |
| Legacy macFUSE name-cache notification policy | With `novncache` and no negative cache, entry invalidations do not enter the native queue; inode attributes still invalidate, and mounted negative lookup/create, same-name replacement, rename replacement, and fresh directory listings converge | `disabled_entry_invalidation_preserves_inode_and_attr_notifications`; `legacy_novncache_namespace_changes_do_not_need_entry_notifications` | `cargo test -p studiofs-macfuse --lib disabled_entry_invalidation_preserves_inode_and_attr_notifications -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib legacy_novncache_namespace_changes_do_not_need_entry_notifications -- --ignored --nocapture --test-threads=1` (native macFUSE required) |
| macFUSE pooled read replies | Recycled read storage is not zero-filled and may hold an earlier inode's bytes; only the prefix `StudioVfs::read_into_fh` reports as overwritten is replied, while errors and cancellation reply no bytes and return storage to the pool | `read_only_adapter_sparse_read_with_recycled_buffer_replies_zeroed_hole`; `read_only_adapter_records_actual_async_read_bytes_at_eof`; `read_only_adapter_queued_read_error_with_recycled_buffer_returns_errno_only`; `read_only_adapter_cancel_during_vfs_fill_recycles_buffer_without_reply`; `read_into_fh_reused_read_windows_overwrite_dense_holes_and_eof` | `cargo test -p studiofs-macfuse --lib read_only_adapter -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib read_buffer -- --nocapture`<br>`cargo test -p studiofs-vfs --lib read_into_fh_reused_read_windows_overwrite_dense_holes_and_eof -- --nocapture` |
| macFUSE read-buffer size classes and budget | A reused read buffer must come from the same power-of-two class and cover the request; a miss allocates the whole class (at most 8 MiB) and larger requests are never retained; idle storage stays within 32 buffers and 32 MiB, and oldest-first eviction keeps the just-recycled buffer | `acquire_reuses_storage_across_a_power_of_two_size_class`; `acquire_reuses_the_most_recently_recycled_buffer_among_equal_capacities`; `acquire_allocates_class_sized_storage_and_keeps_other_classes_idle`; `small_request_does_not_reuse_a_large_buffer`; `recycle_evicts_oldest_buffers_to_stay_within_the_retained_budget`; `recycle_under_count_pressure_keeps_the_newly_recycled_larger_buffer`; `recycle_under_byte_pressure_keeps_the_newly_recycled_buffer`; `recycle_caps_the_buffer_count`; `read_only_adapter_reuses_queued_read_buffer_after_reply_completion`; `read_only_adapter_allocates_a_new_size_class_for_a_larger_followup_read` | `cargo test -p studiofs-macfuse --lib read_buffer -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib read_only_adapter_allocates_a_new_size_class_for_a_larger_followup_read -- --nocapture` |
| macFUSE read-only handles for unpublished local state | Read-only handles use buffered (non-direct) reads with `keep_cache` off for active writers and locally dirty files, so a just-written file can be mapped and executed; only unknown-state and oversized files use `direct_io`, and a stable empty file keeps buffered reads | `unpublished_adapter_read_executes_exact_kernel_requested_range`; `stable_empty_file_keeps_buffered_macfuse_reads`; `read_only_open_policy_reuses_generation_attr_for_direct_io`; `adapter_dirty_write_release_drops_cache_after_final_write_capable_handle`; `adapter_locally_materialized_write_release_drops_unpublished_kernel_cache_observation`; mounted `mounted-macos-mmap-exec` | `cargo test -p studiofs-macfuse --lib unpublished_adapter_read_executes_exact_kernel_requested_range -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib stable_empty_file_keeps_buffered_macfuse_reads -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib read_only_open_policy_reuses_generation_attr_for_direct_io -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib adapter_dirty_write_release_drops_cache_after_final_write_capable_handle -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib adapter_locally_materialized_write_release_drops_unpublished_kernel_cache_observation -- --nocapture`<br>`target/debug/studiofs-e2e run mounted-macos-mmap-exec --studiofs-bin target/debug/studiofs --retain always --timeout 300s` |
| Prepared-read handoff to local overlays | A foreground read prepared before a local overlay is published or committed must re-check local pending state before execution and must not return stale hole or base bytes; local spans are claimed before current metadata is resolved for the remaining ranges | `prepared_read_survives_local_overlay_publication_before_execution`; `prepared_published_read_uses_new_local_write_after_overlay_commit` | `cargo test -p studiofs-vfs --lib prepared_read_survives_local_overlay_publication_before_execution -- --nocapture`<br>`cargo test -p studiofs-vfs --lib prepared_published_read_uses_new_local_write_after_overlay_commit -- --nocapture` |
| Ready-attr supersede against concurrent writes | A fully published attr retires local regular-file state only while foreground writes to that inode are held off and no writer slice is still materializing; a write accepted during the decision keeps its bytes and EOF | `ready_attr_supersede_keeps_write_accepted_inside_decision_window`; `ready_attr_supersede_keeps_materializing_writer_slices` | `cargo test -p studiofs-vfs --lib ready_attr_supersede_keeps` |
| Sequential RAM read-ahead coherence | Chunks loaded ahead of a sequential stream serve later reads byte-exactly, including forward overlapping and chunk-straddling requests and the short read at EOF; a write through another handle, a seek, or any inode invalidation discards them so the next read returns current bytes; only opted-in handles with a nonzero depth read ahead, and macFUSE opts in read-only handles with either UBC caching or `direct_io`, WinFSP opts in uncached read-only handles, and the lead always covers the next request; idle/shared lead selection reacts to background disk work and holds the shared lead for two seconds | `ram_readahead_serves_sequential_reads_from_loaded_chunks`; `ram_readahead_serves_forward_overlapping_reads_from_loaded_chunks`; `ram_readahead_returns_new_bytes_after_another_handle_writes`; `ram_readahead_seek_discards_chunks_and_reads_requested_range`; `ram_readahead_returns_short_read_at_eof_from_last_chunk`; `ram_readahead_requires_handle_opt_in_and_nonzero_depth`; `ram_readahead_depth_holds_shared_limit_after_background_work`; `ram_readahead_depth_recovers_after_deferred_release`; `ram_readahead_lead_covers_requests_larger_than_depth`; `read_only_open_enables_sequential_ram_readahead`; `memory_direct_io_open_enables_sequential_ram_readahead`; `uncached_read_only_open_enables_sequential_ram_readahead`; `read_only_open_with_sampled_memory_keeps_kernel_io` | `cargo test -p studiofs-vfs --lib ram_readahead -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib open_enables_sequential_ram_readahead -- --nocapture`<br>`cargo test -p studiofs-macfuse --lib read_only_open -- --nocapture`<br>`cargo test -p studiofs-winfsp --lib uncached_read_only_open -- --nocapture` |
| Last-handle kernel attribute refresh | The kernel attribute refresh after the last handle closes is delivered after the release drain, including when local state was flushed while the writer was open, when the visible size is current only after deferred release, and when the release future is cancelled while waiting for materialization; accepted writes keep the refresh pending | `release_fh_invalidates_kernel_attrs_after_dirty_last_handle_close`; `release_fh_invalidates_attrs_after_local_state_was_flushed_while_writer_open`; `deferred_last_handle_release_invalidates_attrs_after_visible_size_is_current`; `release_fh_cancelled_while_waiting_for_materialization_still_invalidates_attrs` | `cargo test -p studiofs-vfs --lib release_fh_ -- --nocapture`<br>`cargo test -p studiofs-vfs --lib deferred_last_handle_release_invalidates_attrs_after_visible_size_is_current -- --nocapture` |

The macFUSE `host_memory_reports_nonzero_reclaimable_bytes` smoke test is
ignored by default because it requires nonzero reclaimable host memory. Run it
separately on macOS with
`cargo test -p studiofs-macfuse --lib host_memory_reports_nonzero_reclaimable_bytes -- --ignored --nocapture`.

## Infra-Backed Distributed Contract Matrix

These checks require live PostgreSQL and/or S3 because they validate peer
visibility, shared lease lifecycle, or mounted end-to-end behavior.

| Scenario | Contract focus | Primary checks | Focused commands |
|---|---|---|---|
| PG-backed hard-lock lease lifecycle | PostgreSQL is the shared lock authority for grant, renewal, expiry, and NOTIFY-driven known-lock refresh | `test_pg_file_lock_lease_blocks_peer_until_release`; `test_pg_file_lock_lease_expires_for_peer`; `test_pg_file_lock_lease_renew_keeps_peer_blocked`; `test_pg_file_lock_known_state_refreshes_from_notify` | `cargo test -p studiofs-meta test_pg_file_lock_lease_blocks_peer_until_release -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta test_pg_file_lock_lease_expires_for_peer -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta test_pg_file_lock_lease_renew_keeps_peer_blocked -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta test_pg_file_lock_known_state_refreshes_from_notify -- --ignored --nocapture --test-threads=1` |
| Peer-visible lock enforcement | a remote peer must block on the lease while the holder still owns it | `pg_backed_flock_blocks_conflicting_peer_until_unlock` | `cargo test -p studiofs-vfs --test vfs_test pg_backed_flock_blocks_conflicting_peer_until_unlock -- --ignored --nocapture --test-threads=1` |
| New-file first visibility and metadata-only publish apply | a new file stays hidden until its first complete version exists, and peers refresh attrs only after publish/apply | `remote_attr_cache_refreshes_after_nested_publish_sync`; `test_pg_nested_temp_rename_then_publish_visible_on_remote_peer` | `cargo test -p studiofs-vfs --test vfs_test remote_attr_cache_refreshes_after_nested_publish_sync -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta test_pg_nested_temp_rename_then_publish_visible_on_remote_peer -- --ignored --nocapture --test-threads=1` |
| S3 payload availability does not imply visibility | upload progress alone must not switch peer visibility, and published-file updates keep the previous committed version until the next complete publish | `upload_completion_batching_does_not_change_visibility_contract`; `remote_clients_keep_previous_committed_version_during_update`; `test_pg_publish_switch_is_atomic_across_peers`; `atomic_switch_to_new_incarnation_after_full_commit` | `cargo test -p studiofs-vfs --test vfs_test upload_completion_batching_does_not_change_visibility_contract -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-vfs --test vfs_test remote_clients_keep_previous_committed_version_during_update -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta test_pg_publish_switch_is_atomic_across_peers -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-vfs --test vfs_test atomic_switch_to_new_incarnation_after_full_commit -- --ignored --nocapture --test-threads=1` |
| Local replacement rename lifetime | displaced handles retain exact accepted bytes and support writes; surviving hard links retain data; final cleanup waits for the last name and handle | `displaced_entry_rename_overwrite_preserves_displaced_open_handle_data`; `displaced_entry_rename_overwrite_keeps_displaced_inode_reachable_by_hardlink`; `displaced_entry_final_unlink_preserves_open_inode_until_last_handle_closes` | `cargo test -p studiofs-vfs --lib displaced_entry_ -- --nocapture` (local buffered and fsync-call cases; separate from mounted and crash validation) |
| Recoverable trash format boundary | Format 6 is required before any retained entry exists; the actual v0.2.2 decoder rejects the format-6 header and checkpoint suffix, and an unknown capability flag alone is not accepted as a boundary | `v0_2_2_decoder_rejects_next_format_before_decoding_new_fields`; `actual_old_checkpoint_decoder_rejects_new_checkpoint_suffix`; `v0_2_2_decoder_does_not_treat_unknown_capability_as_format_boundary` | `cargo test -p studiofs-meta --test trash_compatibility` (an old mounted binary against an upgraded volume is not exercised) |
| Recoverable trash TTL policy and shared setting | Whole-day TTL defaults to 0 (disabled); expiry is measured from the initial deletion time with the current period; 0 stops new retention but existing entries expire under the last positive period; the shared setting is a PostgreSQL CAS that converges on peers and survives `studiofs load` | `new_volume_disables_retention_and_expiry`; `expiry_uses_initial_deletion_time_and_inclusive_whole_day_boundary`; `disabling_stops_admission_but_preserves_expiry`; `positive_changes_apply_to_existing_entries`; `trash_days_accepts_only_whole_nonnegative_days`; `test_pg_volume_settings_authoritative_cas_converges_two_clients`; `load_seeds_trash_authority_and_rejects_existing_trash_rows` | `cargo test -p studiofs-meta --lib trash`<br>`cargo test -p studiofs --bin studiofs trash`<br>`cargo test -p studiofs-meta --lib test_pg_volume_settings_authoritative_cas_converges_two_clients -- --ignored --test-threads=1` (live PostgreSQL)<br>`cargo test -p studiofs --bin studiofs load_seeds_trash -- --ignored --test-threads=1` (live PostgreSQL) |
| Recoverable trash visibility and permissions | Listing follows the original parent's current ACL; a revoked, missing or trashed original parent hides the entry and a recreated path grants nothing; purge needs original-parent write; restore needs original-parent and destination write; there is no administrator bypass | `revoked_original_parent_write_refuses_purge_and_restore_but_keeps_listing`; `revoked_original_parent_hides_warmed_sidecar_from_lookup_and_reads`; `trashed_original_parent_hides_its_retained_entries`; `missing_original_parent_hides_entry_and_recreated_path_grants_nothing`; `directory_trash_view_subtree_respects_original_parent_acl`; `retained_restore_denies_without_source_or_original_parent_write` | `cargo test -p studiofs-vfs --lib trash`<br>`cargo test -p studiofs-vfs --lib retained_`<br>`cargo test -p studiofs-vfs --test vfs_test retained_restore_denies_without_source_or_original_parent_write`<br>`cargo test -p studiofs-vfs --test vfs_test retained_ -- --ignored --test-threads=1` (live PostgreSQL and S3) |
| Recoverable trash restore versus purge/expiry | The first shared terminal transition wins; a losing offline restore keeps its accepted bytes, inode and hard-link identity under fresh object IDs, and a losing purge or child delete is retired without deleting the restored live graph; physical reclaim goes only through the shared GC queue and the janitor | `test_pg_retained_restore_purge_conflict_preserves_local_loser`; `test_pg_retained_expiry_conflicts_with_offline_restore_like_purge`; `test_pg_retained_child_purge_versus_peer_restore_never_deletes_live_child`; `test_pg_retained_purge_settlement_reclaims_through_gc_queue`; `retained_restore_losing_to_settled_peer_purge_preserves_inode_and_bytes`; `retained_purge_settlement_defers_while_a_read_only_handle_is_open` | `cargo test -p studiofs-meta --lib pg_engine::tests::lifecycle::test_pg_retained_ -- --ignored --test-threads=1`<br>`cargo test -p studiofs-vfs --test vfs_test retained_ -- --ignored --test-threads=1` (both live services) |
| Recoverable trash mounted acceptance | Native Move to Trash, listing, restore and Clear through real mounts; direct unlink bypasses retention; crash replay with S3 down, cold bootstrap and janitor protection on PostgreSQL/S3 | `winfsp_native_trash_restore_and_clear_shell_probe`; `winfsp_native_trash_directory_partial_clear_shell_probe`; `winfsp_default_disabled_trash_is_destructive_shell_probe`; `mounted_linux_gio_trash_retains_lists_restores_and_clears`; E2E `mounted-macos-recoverable-trash-two-client`, `mounted-recoverable-trash-two-client`, `mounted-recoverable-trash-s3-crash-replay`, `mounted-recoverable-trash-durability`, `mounted-recoverable-trash-cold-bootstrap`, `mounted-recoverable-trash-janitor-gc` | `cargo test -p studiofs-winfsp --test mount_sanity winfsp_native_trash_ -- --ignored --test-threads=1`<br>`cargo test -p studiofs-winfsp --test mount_sanity winfsp_default_disabled_trash_ -- --ignored --test-threads=1` (both need a free `STUDIOFS_WINFSP_TEST_MOUNT_POINT`)<br>`target/debug/studiofs-e2e run <scenario> --platform linux-fuse --infra compose ...`<br>`target/debug/studiofs-e2e run mounted-macos-recoverable-trash-two-client --studiofs-bin target/debug/studiofs --platform macos-fuse --infra compose --retain always`<br>Interactive Explorer, Nautilus, Finder UI, and FSKit require separate acceptance |
| Shared mount access | New mounts require a live, authorized volume UUID read. Attached mounts survive outages and partial command denials. A heartbeat rejection of authentication or the volume UUID read triggers shutdown and preserves the local journal. | `mount_access_redis_proves_the_bound_volume_even_with_deferred_startup`, `mount_access_postgres_classifies_only_explicit_denials`, `mount_access_command_denial_preserves_mount_and_local_work`, `mount_access_publication_denial_records_failure_without_revoking`, `mount_access_notifications_retry_after_denied_subscription`, `mount_access_redis_channel_denial_keeps_mount_until_auth_rejection`, `mount_meta_session_refuses_unreachable_controller_even_with_local_redb` | `cargo test -p studiofs-meta --features redis --lib mount_access`<br>`cargo test -p studiofs --bin studiofs mount_meta_session` |
| Unclean shutdown while PostgreSQL is down | A writer killed after `fsync` with PostgreSQL and S3 down retains its durable graph. Native remount requires restored controller access while S3 can stay down. Pending data publishes after services return. Unfenced or repairing images still require graph repair (ADR 0013). | `fenced_unclean_pg_image_keeps_local_graph_without_postgres_repair`; `unfenced_or_repairing_unclean_pg_image_still_requires_repair`; `publication_requires_a_durable_local_journal`; `established_client_reopened_offline_keeps_write_authority`; `deferred_mount_reopen_gains_offline_authority_only_after_postgres_is_unreachable`; `fresh_or_repairing_client_reopened_offline_stays_read_only`; E2E `mounted-recoverable-trash-durability` | `cargo test -p studiofs-meta --lib unclean_pg_image`<br>`cargo test -p studiofs-meta --lib publication_requires_a_durable_local_journal`<br>`cargo test -p studiofs-meta --lib reopened_offline`<br>`cargo test -p studiofs-meta --lib deferred_mount_reopen`<br>`cargo run -p studiofs-e2e -- run --scenario mounted-recoverable-trash-durability --studiofs-bin target/release/studiofs` |
| Linux FUSE displaced open directory | `fstat` on an open directory replaced by rename or removed by `rmdir` reports its last attributes (including a setattr reply or a still-queued deferred setattr) with `nlink = 0` until the last directory handle is released; `rmdir` retires the removed directory's cached attributes, and every removal drops the link count of a still-queued deferred setattr | `open_directory_getattr_survives_displacement_until_release`; `directory_lifetime_rename_over_directory_with_deferred_setattr_reports_zero_links`; `rmdir_invalidates_removed_directory_attr_cache`; `rmdir_retargets_after_rename_while_waiting_for_namespace_barrier`; `rmdir_waits_for_deferred_replacement_after_target_barrier`; `rmdir_resets_skipped_heal_state_when_target_changes`; `rmdir_with_deferred_setattr_reports_zero_links`; `unlink_with_deferred_setattr_reports_zero_links` | `cargo test -p studiofs-linux-fuse --lib open_directory_getattr`; `cargo test -p studiofs-vfs --lib directory_lifetime_`; `cargo test -p studiofs-vfs --lib rmdir_invalidates_removed_directory_attr_cache`; `cargo test -p studiofs-vfs --lib rmdir`; `cargo test -p studiofs-vfs --lib with_deferred_setattr_reports_zero_links` (unit tests; mounted xfstests generic/035 is a separate gate) |
| Linux FUSE export handles | Init requests `FUSE_CAP_EXPORT_SUPPORT` when the kernel offers it; `LOOKUP(ino, ".")` resolves a linked inode by number and reports `ENOENT` (kernel `ESTALE`) for an unlinked, removed, or never-allocated inode; `LOOKUP(dir, "..")` returns the directory's authoritative parent after rename and `ENOTDIR` for non-directories | `init_requests_export_support_only_when_kernel_offers_it`; `export_handle_lookups_resolve_linked_inodes_and_reject_unlinked_ones` | `cargo test -p studiofs-linux-fuse --lib export_handle`; `cargo test -p studiofs-linux-fuse --lib init_requests_export_support` (unit tests; mounted xfstests generic/426, 467, 477, 756, 777 are a separate gate) |
| Open-handle snapshot semantics across rename, overwrite, and delete | peers must converge to the right published inode/path view without exposing partial rename or delete states | `remote_snapshot_reads_nested_file_after_temp_rename_publish`; `remote_snapshot_switches_nested_overwrite_to_replacement_inode`; `test_pg_reopen_after_remote_rename_overwrite_recovers_without_discover`; `test_pg_reopen_after_publish_then_remote_unlink_recovers_without_discover` | `cargo test -p studiofs-vfs --test vfs_test remote_snapshot_reads_nested_file_after_temp_rename_publish -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-vfs --test vfs_test remote_snapshot_switches_nested_overwrite_to_replacement_inode -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta test_pg_reopen_after_remote_rename_overwrite_recovers_without_discover -- --ignored --nocapture --test-threads=1`<br>`cargo test -p studiofs-meta test_pg_reopen_after_publish_then_remote_unlink_recovers_without_discover -- --ignored --nocapture --test-threads=1` |
| Known published reads while PG is unavailable | a persisted paired allocator state must allow offline reopen and local ID allocation without fabricating new shared truth, and already published payload objects remain readable | `id_reservation_recovery_trusted_state_allocates_offline_after_reopen`; `test_pg_remote_client_reads_committed_blocks_without_local_staged_mirror` | `cargo test -p studiofs-meta id_reservation_recovery_trusted_state_allocates_offline_after_reopen -- --nocapture`<br>`cargo test -p studiofs-meta test_pg_remote_client_reads_committed_blocks_without_local_staged_mirror -- --ignored --nocapture --test-threads=1` |
| Metadata migration load guard | `load` into a new metadata server must not inherit reachability accounting or upload-ledger rows for the dumped UUID; such rows reject the load without changes, name the blocking tables, and a row committed while `load` waits on the volume row lock is still seen | `dump_load_rejects_replacing_uuid_with_reachability_or_upload_state`; `dump_load_into_new_metadata_server_ignores_other_volume_accounting`; `dump_load_rejects_accounting_row_committed_while_load_waits` | `cargo test -p studiofs --test dump_load_test dump_load_rejects_replacing_uuid_with_reachability_or_upload_state -- --ignored --exact --test-threads=1`<br>`cargo test -p studiofs --test dump_load_test dump_load_into_new_metadata_server_ignores_other_volume_accounting -- --ignored --exact --test-threads=1`<br>`cargo test -p studiofs --test dump_load_test dump_load_rejects_accounting_row_committed_while_load_waits -- --ignored --exact --test-threads=1` |

### Local Cache Exhaustion Note

The append and overwrite guarantees above apply only after a write is accepted
into the local-first path. If the local cache cannot persist more bytes,
StudioFS must fail locally before remote publication is even relevant.

Pair append/overwrite changes with this local-backend pressure guard:

```bash
cargo test -p studiofs-cache local_backend_returns_capacity_exhausted_for_non_evictable_pressure -- --nocapture
```

This is a focused local-backend capacity regression, not a full mounted
`ENOSPC` scenario. Use it as the current disk-full-style acceptance check until
the matrix grows a dedicated end-to-end local-volume exhaustion workflow.

## Platform Bridge Matrix

Run these when a change touches bridge callback sequencing, flush ownership, or
real mounted I/O behavior.

| Platform | Focus | Primary checks | Command |
|---|---|---|---|
| Linux libfuse3 | mounted bridge parity smoke; see Linux platform release gate below for distro release policy | `mounted_regular_file_io_is_visible_across_reopen`; `mounted_namespace_mutations_are_visible_through_readdir` | `cargo test -p studiofs-linux-fuse mounted_ -- --ignored --nocapture --test-threads=1` |
| Windows WinFSP | mounted create/write/read/readdir/delete/unmount lifecycle | `winfsp_mount_write_read_unmount_smoke` | `$env:STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS='1'; $env:STUDIOFS_WINFSP_TEST_MOUNT_POINT='Z:'; cargo test -p studiofs-winfsp --test mount_sanity winfsp_mount_write_read_unmount_smoke -- --ignored --nocapture --test-threads=1` |
| Windows WinFSP sequential writer | large sequential writer must use WinFSP cleanup flush/purge while keeping StudioFS non-delete cleanup callback handling observational | `winfsp_mount_sequential_writer_validation_smoke` | `$env:STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS='1'; $env:STUDIOFS_WINFSP_TEST_MOUNT_POINT='Z:'; cargo test -p studiofs-winfsp --test mount_sanity winfsp_mount_sequential_writer_validation_smoke -- --ignored --nocapture --test-threads=1` |

### Linux Platform Release Gate

This is the Linux libfuse3 release gate after mounted correctness exists.
Version minimums are in the [platform requirements](releases.md#install-the-platform-requirements).
Validate Ubuntu 24.04+ first, then Rocky Linux 9.4+. Rocky Linux 8.6+ is
best-effort only and must not change the Ubuntu 24.04+ or Rocky Linux 9.4+
release decision.

Required correctness evidence:

- create/write/read/close/reopen;
- mkdir/readdir/rename/unlink/rmdir;
- setattr/truncate;
- symlink/readlink/link;
- xattr get/set/list/remove;
- statfs and access-style behavior;
- flush/fsync/release local-only semantics;
- kernel invalidation;
- graceful unmount and VFS shutdown.

Adaptive-cache evidence must additionally prove:

- the second clean reopen/read uses the kernel page cache without increasing
  VFS read bytes;
- overwrite and remote invalidation change the mounted checksum, including for
  a reader that was already open;
- dirty/active-writer and larger-than-available-memory files use direct I/O;
- truncate, append, sparse write, rename-overwrite, unlink, hardlink, and xattr
  operations cannot reuse a stale generation;
- signal/unmount with pending writes and invalidations has no hung request,
  leaked callback, or notification use-after-free;
- duplicate `flush`, `fsync`, `fdatasync`, and final `release` preserve the
  local-first durability contract.

Start with the current Linux mounted smoke surface on each target distro:

```bash
cargo test -p studiofs-linux-fuse mounted_ -- --ignored --nocapture --test-threads=1
```

Then collect mounted workload evidence from the active Linux mount. From the
repo root, run the media gate; it must measure large sequential write, large
sequential read, warm repeated read, flush/fsync latency, callback latency, CPU,
memory, and upload/backpressure observability:

```bash
bash ./tools/perf/validate-bench-linux.sh \
  --mount-point /mnt/studio/myvolume \
  --profile write-path-gate \
  --big-file-size 8GB \
  --block-size 4MB \
  --threads 1
```

Small-file gates must use Unity/Unreal-style project tree workloads: metadata
operations, small reads/writes, directory scans, and reopen patterns. Use the
mounted `studiofs devbench` small-file recipe above as the current evidence
surface and archive command, stdout, environment, summary, and JSON report under
`target/perf`.

Run five identical repetitions of current-main/direct, feature/direct,
feature/adaptive, and (when available) the reference implementation on the same host and storage.
Include 4/16/64 KiB small files (10,000 files, eight threads), cold/warm
sequential and random reads, repeated reopen reads, a file larger than
available memory, and concurrent writes where an inode barrier runs while
another inode remains busy. Compare median, p95, and p99.

Merge requires zero stale checksums, hangs, leaked callbacks, or durability
failures. Feature/direct may regress current-main/direct by at most 5% at the
median and 10% at p95/p99. Adaptive may regress direct by at most 5% in any
mandatory workload and must improve at least one warm/reopen-read workload by
5% or more. The second warm pass must add zero VFS read bytes.

`direct` is the tested operational rollback and requires a remount. Raw
`/dev/fuse` is no longer a separate runtime profile.

## Scratch layer gate (ADR 0014)

[ADR 0014](adr/0014-local-only-scratch-layer.md) keeps `.studiofsignore`-matched
paths and built-in `._*` AppleDouble sidecars in a local-only scratch layer.
The mounted gate exercises the eight scratch validation scenarios on Linux FUSE and
macFUSE. The focused checks cover additional ADR contracts below.

| Invariant | Mounted E2E scenario (`studiofs-e2e`) | Focused unit/CLI checks |
|---|---|---|
| Scratch writes add zero `event_log` rows and zero S3 PUTs; peers never see them | `mounted-scratch-isolation-two-client` | `cargo test -p studiofs-vfs --lib scratch_storage` |
| Atomic save (`shot.exr.tmp` -> `shot.exr`) promotes in place with the same inode and zero writer payload copy; peers read final bytes | `mounted-scratch-atomic-save-two-client` | `cargo test -p studiofs-vfs --lib scratch_promote` |
| Scratch metadata and payloads survive clean unmount/remount and forced mount-process kill on the creating client | `mounted-scratch-durability` | `cargo test -p studiofs-vfs --lib scratch_storage` |
| Removing a `.studiofsignore` rule auto-promotes eligible scratch entries on all clients, merges shared directories per ADR 0012, and leaves still-matching children scratch | `mounted-scratch-auto-promote-two-client` | `cargo test -p studiofs-vfs --lib scratch_auto_promote` |
| A peer's tracked entry wins over a local scratch name; the displaced scratch entry appears locally as `<name>.scratch-conflict-<n>` and stays hidden from peers | `mounted-scratch-conflict-two-client` | `cargo test -p studiofs-meta --lib scratch_conflict` |
| Peer removal of a tracked parent relocates local scratch children to orphans; `studiofs scratch list --orphaned` surfaces them and `studiofs scratch restore` restores them cleanly | `mounted-scratch-orphan-restore-two-client` | `cargo test -p studiofs --bin studiofs cli::scratch` |
| Demoting a cached tracked file into a scratch directory removes it on peers and keeps bytes locally offline; demoting an uncached tracked file fails with `EXDEV` | `mounted-scratch-demote-two-client` | `cargo test -p studiofs-vfs --lib scratch_demote` |
| Built-in `._*` AppleDouble sidecars keep real data on the creating client across remount with zero `event_log` rows and zero S3 PUTs | `mounted-scratch-appledouble-two-client` | `cargo test -p studiofs-vfs --lib scratch_storage` |

| Additional ADR 0014 contract | Focused evidence |
|---|---|
| Git ignore syntax, precedence, volume case folding, protected rule files, AppleDouble override | `cargo test -p studiofs-vfs --test scratch_rules` |
| Rule refresh on local writes and foreign updates, last compiled rules during edits, pin lifetime and persistence | `cargo test -p studiofs-vfs --lib ignore_rules` |
| Sticky tracked classification, scratch subtree and local namespace operations, reserved xattr, last-close reclamation, `ENOTEMPTY`, rename and hardlink class boundaries | `cargo test -p studiofs-vfs --lib scratch_storage` |
| Physical reserve rejection and scratch payload retention under cache pressure | `scratch_storage_rejects_writes_below_cached_reserve`, `scratch_payload_survives_budget_and_physical_pressure` |
| Scratch payloads do not count as dirty or pending upload; scratch status reports conflicts, orphans and limit state | `scratch_payloads_never_count_as_dirty_or_pending_upload_in_status`, `format_scratch_status_section_renders_all_required_fields` |
| Promotion journal order, retained replace identity, pending-upload demotion, subtree limits, quiet period, rate limiting and shutdown join | `scratch_explicit_promote_keeps_rename_journal_order`, `cargo test -p studiofs-vfs --lib scratch_storage`, `cargo test -p studiofs-vfs --lib scratch_auto_promote` |
| Peer rename carries scratch children; replay merges directories and snapshot restore relocates orphans | `replay_parent_rename_and_adr_0012_directory_merge_carry_and_reparent_scratch_children`, `snapshot_restore_relocates_orphaned_scratch_entries_and_resolves_conflicts` |
| Snapshot export excludes scratch, GC keeps scratch payload roots live, and fsck checks scratch metadata | `export_snapshot_excludes_all_scratch_entries`, `scratch_overlay_roots_are_cache_live_and_displaced_on_overwrite`, `fsck_detects_and_repairs_scratch_inconsistencies` |
| Mounted and offline scratch tooling, including cleanup and explicit promotion | `mounted_scratch_commands_work_over_control_api`, `offline_scratch_commands_work_end_to_end`, `scratch_explicit_promote_path_promotes_over_limit_directory_and_clears_status` |
| Bounded rule prefetch timeout on first mount, scratch exclusion from logical quota, and unchanged remote janitor behavior | Dedicated evidence pending |

Linux FUSE acceptance (WSL2 + Docker Compose) passed all eight scenarios with
rebuilt `studiofs` and `studiofs-e2e` binaries. The review rerun's
report is `target/e2e-runs/sfs1083-review-linux-fuse/report.json`, with
per-scenario summaries in the same run directory.
Native macFUSE acceptance requires running the same eight scenarios on a macOS
host with macFUSE.

## Planned: payload compression gate (ADR 0015)

[ADR 0015](adr/0015-adaptive-zstd-payload-compression.md) is implemented in the
Linear project "[0.2.4] Compression". Each invariant gets its tests in the
owning issue; this table names the evidence that must exist before the gate
closes.

| Invariant | Evidence (owning issue) |
|---|---|
| v2 objects and 1 MiB SFEC frames still round-trip after the frame size becomes per-object | fixed 1 MiB fixture decrypt; 64 KiB full and range decrypt tests |
| STFS v3 geometry is validated before chunk data is used; decompression never exceeds the derived chunk length | v3 encode/decode and rejection tests; v3 baseline fixture |
| Incompressible data exits at the probe and stays STFS v2 | probe tests; criterion benchmark with at most 3% upload loss against `off` |
| The policy is shared, replicated, and read from the local view at upload preparation | settings serde, revision ordering, CLI CAS, replication tests |
| The local cache, stage files, and writer state never hold compressed bytes | upload and full-fetch round-trip tests |
| A small cold read of a compressed object needs at most three reads and does not fetch the whole object | `store::tests::payload_range_v3_reads_only_selected_chunks_with_three_requests` |
| Logical quota is unchanged by compression | quota regression test |
| Mounted write, cold range read, full read, and policy switch work across clients | `studiofs-e2e` compression scenario on macFUSE and Linux FUSE |

## Planned: per-path sync status gate (ADR 0016)

[ADR 0016](adr/0016-per-path-sync-status-and-barrier.md) uses the
[sync health v1](diagnostics-sync-health.md) vocabulary. The ordinary tests
below cover local behavior and runner assertions. Both mounted stages and
the xfstests comparison remain **planned and unverified**. Follow the
[mounted qualification steps](tests.md#mounted-path-sync-qualification)
and retain evidence for each platform and backend.

| Invariant | Ordinary tests |
|---|---|
| Only fresh, consistent outbound evidence permits `synced`. Missing evidence must preserve known work and failures. | `published_requires_live_shared_evidence_and_matching_epochs`, `uploading_and_sticky_error_survive_missing_inputs`, `dirty_attributes_survive_degraded_lifecycle_and_missing_inode_is_unknown`, `concurrent_write_does_not_require_file_session` |
| Logical bytes, object-granular residency and pending payload differ. Unknown pending bytes must stay unknown. | `byte_counts_packed_object_eviction_and_remote_only`, `byte_counts_non_regular_and_missing`, `dirty_attr_cannot_certify_zero_during_payload_handoff`, `metadata_only_pending_has_zero_payload_and_no_unrelated_work` |
| A bounded, cancellable walk keeps a consistent view. It reports skipped subtrees and returns `unknown` on truncation. | `subtree_budget_counts_visible_paths_and_never_follows_symlinks`, `subtree_rename_at_yield_keeps_one_consistent_tree`, `subtree_lists_ignored_scratch_and_trash_without_descending`, `recursive_truncation_and_skipped_golden` |
| The captured watermark alone is insufficient. Wait for shared acknowledgement of late finalization and outstanding cleanup. | `barrier_requires_later_finalize_even_if_initial_cursor_passed`, `barrier_metadata_rename_waits_only_for_captured_watermark`, `barrier_vfs_uploaded_orphan_wakes_only_after_last_gc_ack`, `path_snapshot_cleanup_budget_rejects_incomplete_early_capture`, `path_snapshot_cleanup_budget_protects_acknowledgements_during_churn` |
| IPC v6 checks mount identity, bounds pages and preserves v5 collection. | `ipc_v6_rejects_mismatched_identity_before_status`, `ipc_v6_pages_fit_with_global_indices`, `ipc_v6_locked_discovery_preserves_legacy_collection_and_new_calls`, `v5_mount_rejects_both_commands_before_path_request` |
| Active steps renew idle expiry. The caller deadline still bounds each exchange. Expiration never recaptures. | `idle_ttl_preserves_active_snapshot_and_releases_watches`, `ipc_v6_idle_ttl_follows_progress_until_caller_stops`, `idle_snapshot_expiry_is_terminal_even_with_longer_timeout`, `silent_mount_hits_overall_deadline_without_progress`, `frozen_continuation_preserves_progress_at_deadline` |
| Human and JSON output distinguish unknown, partial and complete results. Mount loss cannot succeed. | `file_directory_and_unknown_golden`, `recursive_pages_preserve_parents_and_bound_the_listing`, `wait_resumes_once_captured_and_keeps_stdout_clean`, `terminal_outcomes_and_expired_token`, `disappearing_mount_never_succeeds`, `wait_requires_a_mount` |
| Virtual attributes expose per-inode state, check access and keep reserved names hidden and read-only. | `size_probe_holds_byte_snapshot_until_invalidation_but_state_is_live`, `read_access_is_checked_even_on_a_memo_hit`, `stored_reserved_names_are_shadowed_on_tracked_and_scratch_inodes`, `virtual_xattr_reserved_prefix_is_read_only_and_hidden` |

| Registered scenario | Runner tests | Pending native evidence |
|---|---|---|
| Stage 1 · 64 · `mounted-path-sync` | `path_sync_uses_the_shared_backend_matrix`, `upload_and_late_ack_require_distinct_progress_on_the_same_capture`, `evidence_requires_capture_and_accepts_restoration_after_mount_loss` | Linux FUSE and WinFSP with disposable PostgreSQL and Valkey, each with S3, plus macFUSE smoke. Check outage and recovery, recursive status, late acknowledgement, separate peer bytes and EOF, rename, later writes and mount loss. |
| Stage 2 · 65 · `mounted-sync-xattrs` | `path_sync_xattrs_are_registered_for_mounted_runs`, `listing_needs_a_control_and_hides_the_whole_prefix`, `rsync_accepts_openrsync_extended_attributes` | Linux FUSE and macFUSE with PostgreSQL. Check direct reads, listing, mutation denial and ordinary attributes through `cp -a` and `rsync -aX` (Apple openrsync uses `-a --extended-attributes`). Compare the Linux xfstests xattr subset separately. Windows uses the CLI. Count FSKit only if shipped. |

Keep these checks in the qualification plan alongside the named tests.

- Exercise stale, restarted and conflicting samples under degraded and
  fatal lifecycles. Neither inbound lag nor connection state proves
  publication. Distinguish local acceptance, disk sync, S3 completion,
  shared publication and peer catch-up.
- Verify walks leave payloads, recency and prefetch demand untouched.
  Count every visible hard link but sum each inode once. Packed-object
  residency across inodes can exceed physical usage.
- Cover cancellation, invalid paths, unflushed handles, unlink with and
  without obligations, sticky errors and publication between check and
  wait. Preserve plain status, all six wait exit codes and bounded
  Health and runtime summary polling across v5 and v6.

## Background local cache scrub gate (ADR 0017)

[ADR 0017](adr/0017-background-local-cache-scrub.md) requires focused cache
and worker tests plus a live mount on macFUSE and Linux FUSE. Run the same
mounted scenario on WinFSP when available.

| Invariant | Evidence (owning issue) |
|---|---|
| Clean entries carry the XXH64 of their exact cached bytes. Dirty and legacy entries have no checksum. Rewrites clear the old checksum. | `entry_checksum_encoding_reads_legacy_rows_without_rewriting_them`, `payload_checksum_follows_upload_identity_and_rewrites`, `process_upload_records_only_matching_whole_payload_checksums` |
| Dirty, Pending, Uploading, pinned, and concurrently changed entries are protected from scrub eviction. | `cargo test -p studiofs-cache --lib evict_corrupt` |
| The worker repairs clean corrupt entries, resumes from a persisted cursor, respects limits and foreground I/O, and joins on shutdown. | `cargo test -p studiofs-cache --lib scrub_cursor` and `cargo test -p studiofs-vfs --lib cache_scrub` |
| Runtime counters and status keep v5 clients working. | `cargo test -p studiofs --bin studiofs cache_scrub` covers `diagnostics_runtime_snapshot_cache_scrub_is_additive_in_v5` and `mounted_status_formats_cache_scrub` |
| The mounted worker refetches objects with a flipped byte, a missing file, or a truncated file. Reads return the original bytes, and an unpublished payload survives a full offline pass unchanged. | `studiofs-e2e run --scenario mounted-cache-scrub --studiofs-bin <rebuilt-binary> --infra compose --retain always` passed on Linux FUSE (WSL) and WinFSP.<br>macFUSE 5.5.0 passed on 2026-11-20 with both binaries rebuilt from `main` at `1c7d6362`. The retained run report is `target/e2e-runs/sfs1121-macfuse-1c7d6362/report.json`. Its `artifacts/scenarios/mounted-cache-scrub/cache-scrub.json` records three refetches, zero refetch failures, and an unchanged unpublished payload. |

## Forward-compatibility gate (ADR 0018)

[ADR 0018](adr/0018-version-identities-and-capability-model.md) and the
[persisted-format audit](persisted-format-compatibility.md) define the 0.2.5
baseline contract. The table maps invariants to their test coverage. The
[0.2.5 release acceptance matrix](release-notes/v0.2.5.md#release-acceptance)
tracks run results and release blockers.

| Invariant | Evidence (owning issue) |
|---|---|
| Unknown `FormatInfo` fields and unknown `MetadataBackend` variants fail closed with typed `UpgradeRequired`, not `Serialization` | `studiofs-meta` unit tests `format_info_decode_reports_unknown_field_as_upgrade_required`, `format_info_decode_reports_unknown_backend_as_upgrade_required`, `format_info_version_is_checked_before_unknown_fields`, `bootstrap_descriptor_keeps_format_info_upgrade_required` |
| Shared volume format, local layout revision, and serving checkpoint format and schema have separate checks | `studiofs-meta` tests `persisted_version_gates_distinguish_volume_and_checkpoint_fields`, `version_identity_range_is_inclusive_and_typed`, and `version_identities_keep_current_baseline_values`. Published fixtures are covered by `published_v0_2_2_format5_volume_requires_upgrade` and `published_v0_2_4_format6_volume_requires_upgrade`. |
| The capability evaluator is deterministic and never allows an operation that needs an unknown required capability, event or payload format; write authority comes only from declared write capabilities | `studiofs-meta` unit matrix `compat::tests::compat_*`, including `compat_unknown_required_read_capability_blocks_every_operation`, `compat_unknown_optional_capability_is_ignored_unless_safety_critical`, `compat_read_capability_never_grants_write_authority`, `compat_checkpoint_reader_mismatch_refuses_bootstrap_and_checkpoint_only`, `compat_missing_or_outdated_schema_component_needs_migration`, `compat_missing_pg_column_maps_to_outdated_schema_component` (a missing column reaches the evaluator as `schema_component_missing`/`schema_component_outdated` from startup validation schema validation), `compat_extra_schema_component_only_forbids_maintenance`, `compat_worse_class_wins_over_earlier_migration_refusal`, `compat_0_2_x_volume_formats_need_studiofs_upgrade` and `compat_evaluation_is_deterministic_and_ordered`; `studiofs-vfs` test `compat_payload_index_identity_matches_cache_constants` pins the payload index identity to `studiofs-cache` |
| Schema migrations are explicit, resumable and never move a component version backwards; an older binary runs no DDL against newer components | `payload_gc_version_marker_is_the_last_statement_and_never_downgrades` and ignored live PostgreSQL `migration_registry_applies_resumes_and_refuses_drift_on_live_postgres` |
| Startup schema validation checks the components and objects the mount uses, including the publication write-requirement column. Additive objects are accepted. A missing required object, component or registry fails closed. Engine-only opens retain their availability fallback. Native mounts require an authorized UUID read and refuse unreachable controllers or timeouts. | `studiofs-meta` unit tests `startup_schema_accepts_baseline_and_newer_additive_components`, `startup_schema_refuses_absent_outdated_or_incomplete_components`, `startup_schema_requires_only_mount_objects`, `startup_schema_unreachable_postgres_falls_back_to_local_first` and `startup_schema_connect_timeout_falls_back_to_local_first`; ignored PostgreSQL test `startup_schema_distinguishes_additive_optional_absent_and_incompatible_schemas` |
| Provisioning and explicit fixture selection write the baseline policy. Schema reconciliation leaves legacy volumes without a policy. Updates keep policy and audit history atomic, preserve retries, and reject stale epochs and unsafe write-requirement rollbacks. Checkpoint identities round-trip through the policy and audit record. | `studiofs-meta` unit tests `volume_protocol::tests::*` and `schema_declares_policy_tables_without_adopting_volumes`. Ignored PostgreSQL tests `volume_protocol_policy_and_write_requirement_on_live_postgres` and `volume_protocol_waiting_update_rechecks_policy_epoch_on_live_postgres`. |
| A raised write requirement rejects publication in the version-bump UPDATE with typed `UpgradeRequired` (`write_requirement_newer`) while the `metadata_format_version` read gate stays unchanged; unknown required capabilities never grant write authority | ignored PostgreSQL test `volume_protocol_policy_and_write_requirement_on_live_postgres`, unit test `unknown_required_capabilities_never_grant_write_authority`; trigger-level fencing planned |
| A read-compatible policy keeps the existing client's local reads available, refuses publication and preserves pending work | `compat_successor_client_reads_baseline_and_activated_successor_volume` and live PostgreSQL `mount_policy_change_freezes_local_writer` |
| A refused volume-settings publication returns a typed reason, not a generic PostgreSQL error | ignored PostgreSQL test `volume_protocol_policy_and_write_requirement_on_live_postgres` |
| Sessions record release, capabilities, epoch and a server-clock lease; expired sessions are reported | `client_session_leases_register_renew_and_close_pg_engines`, `client_session_leases_validate_policy_epoch_and_role_capabilities`, `cutover_dry_run_blocks_active_and_expired_unsupported_sessions_on_live_postgres` (live PostgreSQL, session leases and feature activation) |
| Unknown event tags and wire versions fail closed with a typed reason; tags 19–21 keep decoding | `unknown_wire_tag_is_rejected`, `unknown_wire_version_is_rejected`, `compression_settings_tag19_tag20_default_off_and_tag21_roundtrips` |
| Replay stops at the first event it cannot decode without advancing the replay cursor, and publication uses only encodings the volume protocol allows | ignored PostgreSQL tests `pg_unsupported_event_stops_replay_before_durable_cursor_advance` and `pending_events_stay_unpublished_while_the_policy_cannot_represent_them`; unit tests `publication_negotiates_the_oldest_settings_tag_that_keeps_the_policy`, `publication_refuses_an_event_the_active_protocol_cannot_represent` |
| The settings encoder refuses to publish `VolumeSettings` the policy cannot represent, preserving fields when it negotiates an older tag | `quota_settings_reject_legacy_rewrites_and_roundtrip_tag20`, `publication_negotiates_the_oldest_settings_tag_that_keeps_the_policy` and `publication_refuses_an_event_the_active_protocol_cannot_represent` |
| Bootstrap and pruning keep a checkpoint every supported reader can decode. Unknown format and schema identities fail closed. | `baseline_serving_checkpoint_decodes_format_4`, `successor_serving_checkpoint_matches_pinned_format_5_fixture`, and the serving checkpoint envelope tests cover the wire formats and typed refusal. On Windows with Docker PostgreSQL, `pg_checkpoint_encodings_keep_baseline_and_successor_replayable` passed and covered atomic publication, baseline fallback, stale-cut recovery, and replay to the head after pruning. `captured_checkpoint_bytes_survive_serving_checkpoint_replacement` passed for retained sources. The default CLI `dump_load_restores_volume_and_discovery_reads_data` passed against PostgreSQL and RustFS. ([checkpoint format ExecPlan](../.agent/execplans/SFS-1011-checkpoint-formats.md)) |
| Local redb and payload-index migrations resume or roll back at durable boundaries. The baseline refuses a newer local revision without writes and dirty entries survive migration. | `baseline_dirty_cache_local_revision_resumes_at_every_boundary` (`test-successor`), `baseline_dirty_cache_local_revision_refuses_successor_without_writes`; `baseline_payload_index_fixture_legacy_transition_rolls_back_as_one_transaction`, `baseline_payload_index_fixture_refuses_newer_revision` |
| `studiofs mupdate` adopts format 5 and 6 volumes into format 7, preserves replay state and fences older 0.2.x writers | `published_format_adoption_retries_and_fences_legacy_publication` (live PostgreSQL), `published_format6_upgrade_resumes_after_each_local_stage`, `mounted-forward-compat-matrix` cell 8 |
| `discover` refuses unsupported replay before installing local metadata | `discovery_refuses_unsupported_replay_before_installing_local_metadata` |
| Snapshot mount rejects unsupported artifact versions before download. Maintenance refusal preserves snapshot sources. | `mount_rejects_unsupported_artifact_versions_before_download` (`studiofs-vfs`), `cargo test -p studiofs-meta --lib pg_maintenance_ -- --ignored` |
| `load` refuses a v4 dump before accessing PostgreSQL and directs the operator to restore and adopt with the matching releases | `load_refuses_v4_dump_with_upgrade_instruction` |
| A stale epoch or missing maintenance capability preserves payload claims, snapshot sources, event history and the sweep cursor | `cargo test -p studiofs-meta --lib pg_maintenance_ -- --ignored` and `cargo test -p studiofs --bin studiofs live_cli_maintenance_refusal -- --ignored` |
| The deletion-claim trigger checks the current policy epoch and required maintenance capabilities alongside the volume format and payload GC schema version | `cargo test -p studiofs-meta --lib pg_maintenance_stale_claim -- --ignored` |
| A database-wide Contract is refused while any volume in the database still needs the object | `studiofs-meta` unit tests `volume_protocol::tests::*` and ignored PostgreSQL tests `cutover_dry_run_blocks_active_and_expired_unsupported_sessions_on_live_postgres`, `cutover_activate_and_publication_race_fences_stale_writer`, `two_volumes_retire_feature_in_turn_then_contract_ddl_passes`, `contract_ddl_step_refused_while_any_volume_needs_feature_and_allowed_once_retired_or_available` |
| Expand and Migrate preserve baseline write access, and an explicitly retired feature cannot be deactivated | `expand_and_migrate_keep_baseline_writable_and_deactivate_refused_after_retired`, `contract_requires_explicit_deactivation_to_available` |
| The operator report and Activate preflight list the sessions that would be fenced and pending local work | `compatibility_report_explains_blocked_publication_session_and_local_work`, `cutover_dry_run_blocks_active_and_expired_unsupported_sessions_on_live_postgres` and the [operator checklist](user-guide/en/32-upgrades-and-version-compatibility.md#operator-checklist) |
| A mount recovers pending local writes after a compatible reconnect and preserves them across incompatible policy changes | `mounted-forward-compat-matrix` cells 4–6 and live PostgreSQL `mount_policy_change_freezes_local_writer`, `compatible_epoch_change_during_publication_keeps_local_writer` |
| A publication racing a policy change cannot advance the head or insert a partial batch. Current baseline sessions can publish and legacy volumes without a policy keep their existing write path | `event_publication_fence_rechecks_epoch_after_waiting_for_activation`, `event_publication_fence_requires_current_stamp_per_volume` (live PostgreSQL) |
| STFS v3 objects remain readable byte-for-byte by the baseline | existing `STFS_V3_BASELINE_FIXTURE` tests in `studiofs-data` and `studiofs-vfs` (`test_v3_baseline_fixture`); STFS v2 in 1 MiB SFEC frames: `stfs_v2_baseline_fixture_decodes_with_current_binary` |
| Payload decoding refuses unsupported STFS versions and unknown v3 codecs with typed errors | `test_unsupported_version`, `test_v3_rejects_unknown_codec_as_typed_error` (`studiofs-data`, ADR 0018) |
| Every pinned baseline and legacy fixture matches its manifest SHA-256, and every file in the pinned directories is listed | `pinned_fixtures_match_manifest_checksums`, `pinned_fixture_directories_are_fully_listed` in `crates/studiofs-meta/tests/baseline_fixture_manifest.rs`; [fixture manifest](../crates/studiofs-meta/tests/fixtures/baseline-0.2.5/manifest.json) |
| The current binary reads pinned `VolumeSettings` with compression, one `SFS-EVT` event per tag, the format-4 serving checkpoint, a snapshot artifact, clean and dirty local caches and the payload index | `baseline_volume_settings_decode_with_compression`, `baseline_events_decode_one_per_tag`, `baseline_serving_checkpoint_decodes_format_4`, `baseline_snapshot_artifact_opens_read_only`, `baseline_clean_cache_has_no_unpublished_journal`, `baseline_dirty_cache_keeps_unpublished_journal` (`studiofs-meta`); `baseline_payload_index_fixture_decodes_with_current_binary` (`studiofs-cache`). The format-7 header and v5 dump pins are tracked in the release acceptance matrix. |
| Published v0.2.2 and v0.2.4 volumes require explicit adoption. Checkpoint checksums and pending local operations survive the upgrade. | `published_v0_2_2_format5_volume_requires_upgrade`, `published_v0_2_4_format6_volume_requires_upgrade`, `published_format6_upgrade_resumes_after_each_local_stage` |
| Published 0.2.5 and the current workspace release retain full read-write compatibility on a 0.2.5 volume, including checkpoint bootstrap, event replay, and dirty-work publication after restart | [`mounted-forward-compat-matrix` released-pair mode](tests.md#published-025-and-workspace-release-matrix) |
| On Windows/WinFSP, 0.2.6 opens a stopped 0.2.5 cache in place without a reset and keeps its pending work. A second mount of a held cache fails as busy. 0.2.6 stopped-cache probes do not modify the cache. A clean stop leaves no handles. Write-through files survive an unclean stop, and 0.2.5 can reopen the cache after a clean 0.2.6 stop | `tools/release/windows_cache_upgrade.py` and the [Windows run](tests.md#windowswinfsp-release-verification-for-redb-5) |
| On Linux/FUSE, the same upgrade, busy-mount, read-only probe, crash restart (with `fsync`ed files) and sequential rollback hold, with no process holding a descriptor under the client root or cache after a clean stop. redb 4.4 and 5 handles exclude each other across separate processes, a redb 4.4 read-only holder makes redb 5 report a lock protocol mismatch, and redb 4.4 reopens a file after a clean redb 5 close | `redb_44_and_50_handles_conflict_across_processes` (`studiofs-meta`), `tools/release/windows_cache_upgrade.py` on Linux and the [Linux run](tests.md#linuxfuse-release-verification-for-redb-5) |
| On macOS/macFUSE, the same upgrade, busy-mount, read-only probe, crash restart (with `fsync`ed files) and sequential rollback hold, with `lsof` listing no open file under the client root or cache after a clean stop. Read-only probes on a mounted cache fail closed (`compatibility`, `upgrade --dry-run`) or show mounted diagnostics (`status`). redb 4.4 and 5 handles exclude each other across separate processes there too | `redb_44_and_50_handles_conflict_across_processes` (`studiofs-meta`, macOS), `tools/release/windows_cache_upgrade.py` on macOS and the [macOS run](tests.md#macosmacfuse-release-verification-for-redb-5) |
| The 0.2.5 RC and a compiled test successor follow the support matrix, including crash and rollback cases | `mounted-forward-compat-matrix` and the [crash-injection suite](exec-plans/SFS-1020-crash-rollback-validation.md) |
| Plain event publication uses no extra PostgreSQL round trip per batch compared with v0.2.4 while stale epochs and leases remain fenced | `event_publication_fence_requires_current_stamp_per_volume` and `event_publication_fence_rechecks_epoch_after_waiting_for_activation` exercise the fused SQL fence. The rebuilt macOS Compose trace measured 14 statements per comparable file-payload batch for both v0.2.4 and 0.2.5, and `check_publication_statements.py` exited 0. [crash recovery evidence](exec-plans/SFS-1020-crash-rollback-validation.md#validation-and-acceptance) |
| The test successor reports exactly the identity changes it declares, and no release build or package contains it | `tools/test_successor/build.py` (live baseline/successor diff and `--require-complete` gate), `tools/test_successor/test_build.py` (diff, completeness, and marker-parity unit tests), `declared_changes_match_compiled_identities`, `successor_report_carries_marker_and_changes` (`studiofs-meta --features test-successor`), the successor-marker packaging test in `tools/release/test_package.py`, and the Linux quality step "Test-successor release guard" |

## Encrypted remote object regression gate

Run this gate when encryption-at-rest, `DataStore`, fetch, cache, prefetch,
upload scheduling, or mounted bridge changes could affect encrypted remote
objects. The goal is to catch platform regressions and catastrophic performance
regressions such as whole-file decrypt, crypto work on warm cache hits, or a
foreground read while background upload is active blocking behind writeback.

The fast encrypted-fetch checks prove the shared remote-object path without a
live S3 service:

```bash
cargo test -p studiofs-vfs cache_hit_read_does_not_touch_encrypted_remote_object -- --nocapture
cargo test -p studiofs-vfs foreground_fetch_decrypts_one_remote_object_and_caches_plaintext_payload -- --nocapture
cargo test -p studiofs-vfs prefetch_uses_same_decrypt_path_and_caches_plaintext_payload -- --nocapture
cargo test -p studiofs-vfs random_block_fetch_only_decrypts_requested_remote_object -- --nocapture
cargo test -p studiofs-vfs corrupt_or_swapped_encrypted_objects_fail_before_cache_population -- --nocapture
cargo test -p studiofs-vfs crypto_fetch_failures_are_observed_without_retrying -- --nocapture
cargo test -p studiofs-vfs successful_fetch_records_encrypted_remote_read_counters -- --nocapture
```

The live S3 encrypted-object check verifies the outer SFEC envelope, plaintext
local cache behavior, deterministic tamper failure, and a cold reader using the
same published encrypted remote object:

```bash
cargo test -p studiofs-vfs --test vfs_test encrypted_remote_object_storage_keeps_remote_ciphertext_and_local_plaintext_cache -- --ignored --nocapture --test-threads=1
```

Use the existing focused VFS performance checks for large sequential file
write/read, warm cache hits, and foreground read while background upload is
active. `make_format_info` provisions encrypted-at-rest volumes by default, so
these commands exercise encrypted remote-object configuration when they reach
remote storage:

```bash
cargo test -p studiofs-vfs --test vfs_test test_write_read_large_file -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-vfs --test vfs_test warm_cache_sequential_read_bounded_latency_after_write -- --nocapture
cargo test -p studiofs-vfs --test vfs_test foreground_read_baseline_during_and_post_upload_are_comparable -- --ignored --nocapture --test-threads=1
```

Pair those data-plane checks with the platform bridge smoke rows above when
validating mounted encrypted read/write behavior: run the Linux
`mounted_regular_file_io_is_visible_across_reopen` /
`mounted_namespace_mutations_are_visible_through_readdir` rows and the
`winfsp_mount_write_read_unmount_smoke` row from the Platform Bridge Matrix
above instead of copying those commands into this section.

## Final encrypted-at-rest acceptance gate

Use this as the final closure checklist for the encryption-at-rest milestone.
Agents should run the focused checks they can run locally and ask an operator to
run the full workspace, ignored integration, cross-platform mount, and mounted
performance sweeps.

Required evidence:

- documentation states that StudioFS encrypts remote payload objects before
  object-storage upload;
- documentation states that users do not configure encryption;
- documentation states that local cache remains plaintext intentionally for
  performance;
- documentation states that object storage contains encrypted `SFEC` objects,
  not plaintext `STFS` objects;
- documentation states that only XChaCha20-Poly1305 is supported;
- documentation states that no AES-256-GCM, RSA, user passphrase, KMS, or
  legacy plaintext volume compatibility path exists;
- documentation states the protected and not protected boundaries, including
  object-storage compromise, tamper/swap detection, local cache, process memory,
  metadata, filenames, file sizes, PostgreSQL metadata, and metadata/key access.

Focused local checks:

```bash
cargo test -p studiofs --test architecture_vocabulary_test encryption_at_rest_contract_covers_required_boundaries -- --exact
cargo test -p studiofs --test architecture_vocabulary_test local_first_validation_matrix_covers_encrypted_regression_gates -- --exact
cargo test -p studiofs-data --lib crypto::tests -- --nocapture
cargo test -p studiofs-data --test sfec_envelope -- --nocapture
cargo test -p studiofs-data --test integration_test put_and_get_by_key -- --nocapture
cargo test -p studiofs-vfs cache_hit_read_does_not_touch_encrypted_remote_object -- --nocapture
cargo test -p studiofs-vfs foreground_fetch_decrypts_one_remote_object_and_caches_plaintext_payload -- --nocapture
cargo test -p studiofs-vfs prefetch_uses_same_decrypt_path_and_caches_plaintext_payload -- --nocapture
cargo test -p studiofs-vfs random_block_fetch_only_decrypts_requested_remote_object -- --nocapture
cargo test -p studiofs-vfs corrupt_or_swapped_encrypted_objects_fail_before_cache_population -- --nocapture
cargo test -p studiofs-vfs crypto_fetch_failures_are_observed_without_retrying -- --nocapture
cargo test -p studiofs-vfs successful_fetch_records_encrypted_remote_read_counters -- --nocapture
```

Operator acceptance commands:

```bash
cargo test --workspace --all-targets -- --nocapture
cargo test --workspace --all-targets -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-vfs --test vfs_test encrypted_remote_object_storage_keeps_remote_ciphertext_and_local_plaintext_cache -- --ignored --nocapture --test-threads=1
```

Platform smoke checks:

```bash
cargo test -p studiofs-linux-fuse mounted_ -- --ignored --nocapture --test-threads=1
```

```powershell
$env:STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS='1'
$env:STUDIOFS_WINFSP_TEST_MOUNT_POINT='Z:'
cargo test -p studiofs-winfsp --test mount_sanity winfsp_mount_write_read_unmount_smoke -- --ignored --nocapture --test-threads=1
```

Performance regression checks:

```bash
cargo test -p studiofs-vfs --test vfs_test test_write_read_large_file -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-vfs --test vfs_test warm_cache_sequential_read_bounded_latency_after_write -- --nocapture
cargo test -p studiofs-vfs --test vfs_test foreground_read_baseline_during_and_post_upload_are_comparable -- --ignored --nocapture --test-threads=1
```

The gate passes when remote objects are `SFEC` ciphertext, no plaintext payload
objects are written remotely, local cache remains plaintext, no user-facing
encryption CLI or mount options were added, no legacy plaintext fallback branch
was added, and no AES/RSA implementation was added.

## Focused Benchmark Recipes

These are supplemental benchmark surfaces for the canonical contract. They are
useful after the contract checks above stay green; they are not substitutes for
the correctness-focused rows above.

### Sequential Write + Read Throughput

Use the existing VFS integration benchmark when you need a focused
write-then-read throughput sanity check against the current data path:

```bash
cargo test -p studiofs-vfs --test vfs_test test_sequential_write_performance -- --ignored --nocapture --test-threads=1
```

### Random Read Throughput On Published Data

Use the ignored published-state reopen test when you need a cold-reopen random
read benchmark against committed remote-visible state:

```bash
cargo test -p studiofs-vfs --test vfs_test committed_random_unaligned_reads_match_payload_after_publish_and_cold_reopen -- --ignored --nocapture --test-threads=1
```

### Cache-Cold And Cache-Warm Runs

Cache-cold and cache-warm evidence should come from mounted filesystem
workloads so the report captures VFS policy, bridge behavior, namespace lookup,
and the cache/object pipeline together. Capture an initial cold pass and a
repeat warm pass with the same mounted path, workload shape, cache disk, and
metadata disk.

Use the report's cache-level counters when they are available as diagnostic
evidence, but do not replace the mounted workload with a direct cache-only
benchmark for user-facing parity claims.

### Mounted End-To-End Sequential / Random Runs

Run sequential and random workloads against a mounted StudioFS path after the
mount is already active. Record the workload shape explicitly: access pattern,
block size, read size, file sizes, concurrency, queue depth, and warm-up count.

For repeatable cross-platform artifact capture, use the validation
scripts in `tools/perf` and the layout described in
[docs/perf/benchmark-validation.md](./perf/benchmark-validation.md). They write
command, stdout, JSON report, environment, and summary artifacts under
`target/perf` without overwriting previous runs.

For the configurable developer mounted benchmark surface, start with:

```bash
studiofs devbench /mnt/studio/myvolume \
  --block-size 4MB \
  --big-file-size 1GB \
  --small-file-size 128KB \
  --small-file-count 1000 \
  --threads 4 \
  --json-output reports/studiofs-bench.json
```

On Windows:

```powershell
studiofs devbench Z:\ --block-size 4MB --big-file-size 1GB --threads 4
```

`studiofs bench` must target an active StudioFS mount; direct cache-only runs
remain developer diagnostics rather than user-facing benchmark evidence.

When the mounted runtime exposes upload-state metadata, inspect the human
summary or JSON `local_first_read_comparison` section for the
`during-upload-read` and `post-upload-read` phases. A `post-upload-read` phase
is valid only when upload idle was observed first; otherwise the JSON report
marks it invalid and records the timeout reason.

For mounted parity reports, prefer `studiofs test <mounted-path> --report
<path>`. The JSON report must include:

- `command`, `platform`, and `build`: command identity, run id, OS/arch/family,
  package version, debug/release mode, and git metadata when the build exposes
  it.
- `mounted_runtime`: mounted path, cache root, inferred metadata root when the
  default `<meta-dir>/cache/<uuid>` layout is visible, block/chunk size, read
  size, workload shape, OS, and bridge type.
- `runtime_stats`: raw before/after snapshots, whole-run deltas, and per-phase
  deltas for the mounted runtime stats surface. If the surface is unavailable,
  the report records `available: false` plus warning text instead of failing the
  benchmark.
- `writes.latency_histogram` and `reads.latency_histogram` alongside throughput
  and percentile fields.
- `mounted_observability.writer`: dirty bytes, dirty slice count, frozen slice
  count, staged bytes, and dirty limit.
- `mounted_observability.cached_store`: staging latency/throughput and local
  cache backend latency. Cache hit/miss counters are present when that signal is
  available for the measured path.
- `mounted_observability.upload`: backlog count/bytes, upload throughput,
  retry count, active uploads, and completed upload bytes.
- `mounted_observability.barriers`: flush/fsync/close/cleanup barrier counts
  and the shared flush/fsync/close latency histogram.
- `mounted_observability.post_upload_idle`: whether idle was observed or timed
  out, wait duration, pending upload counts, and the invalid-read reason.

When mounted process observability is available, inspect the `Mounted memory`
terminal table or JSON `mounted_memory`, `mounted_observability.process`, and
`mounted_portable_profile` sections for `rss_bytes_peak`,
`rss_bytes_steady_state`, `virtual_memory_bytes_peak`, CPU average/peak,
process disk IO deltas, allocator `current_bytes` / `peak_bytes`, dirty bytes,
staged bytes, and dirty limits. These fields are best-effort and may be omitted
when the measured run does not expose that signal.

### Small-File Random I/O / Metadata-Sensitive Run

Use this mounted recipe when you want a latency-sensitive small-file benchmark
instead of the larger throughput-oriented defaults:

Use a mounted path for this recipe because it exercises namespace lookups, VFS
policy, cache behavior, and small-read amplification together. Record a random
access pattern with small files such as 4 KiB, 16 KiB, and 64 KiB, a 4 KiB read
size, and enough concurrency/queue depth to expose metadata-sensitive latency.
For the developer command, reduce `--small-file-size`, increase
`--small-file-count`, and keep the target inside the mounted tree:

```bash
studiofs devbench /mnt/studio/myvolume \
  --block-size 4KB \
  --big-file-size 64MB \
  --small-file-size 4KB \
  --small-file-count 10000 \
  --threads 8
```

Use direct cache-only runs only as developer diagnostics when isolating local
cache behavior from the mounted filesystem stack; do not treat them as the
user-facing benchmark workflow.

### Writeback-Heavy End-To-End Run

Use a mounted path and mixed access to keep upload/writeback pressure active
while still measuring read-side service quality:

Record a mounted mixed-access workload with background upload/writeback
pressure, repeated read phases, and enough concurrency/queue depth to expose
foreground service quality during upload.

For a stricter regression gate on the same concern, pair the command above with:

```bash
cargo test -p studiofs-vfs --test vfs_test sequential_foreground_read_throughput_during_upload_meets_minimum -- --ignored --nocapture --test-threads=1
```

## Mounted I/O Parity Gate

Use the local reference implementation mount as the reference for mounted data-plane IO
economics.

Compare directly:

- sequential write throughput
- sequential read throughput
- random read throughput
- cache-warm versus cache-cold read behavior
- foreground read degradation while background upload/writeback is active
- bridge-specific mounted sequential writer throughput on Windows when the
  workload shape is comparable
- foreground callback latency
- peak RSS and steady-state RSS
- CPU during sustained writeback

StudioFS-specific report fields such as `local_first_read_comparison`,
`mounted_memory`, upload backlog, and cache-level counters are required
diagnostics. They explain differences from the reference implementation run; they do not relax
the parity gate by themselves.

Reuse the same workload shape on both filesystems: block size, read size,
concurrency, access pattern, warm/cold setup, cache disk, metadata disk, and
mount options.

### Linux Write-Path Evidence Gate

For each Linux write-path implementation change, collect StudioFS evidence with
`studiofs devbench --profile write-path-gate` and archive it under `target/perf`
with the validation script:

```bash
bash ./tools/perf/validate-bench-linux.sh --mount-point /mnt/studio/myvolume --profile write-path-gate --big-file-size 8GB --block-size 4MB --threads 1
```

The gate uses the `single_file_sequential` workload with `payload_file_count`
set to `1`. The parsed `write_path_gate` JSON section must include
`write_mib_per_sec`, `repeated_read_mib_per_sec`,
`post_drain_warm_read_mib_per_sec`, `cpu_percent`, `dirty_backlog`, and
`top_wait_counter_deltas`. `fio is not required for the StudioFS side`; keep it
only as an optional external comparator for external or raw filesystem baselines
when those mounts cannot be measured with StudioFS tooling.

### Final Mounted Parity Notes

For the performance report, initialize a fresh StudioFS validation volume with the current
`studiofs init` CLI and record the reported block size from the command output.
The current public `init` surface does not accept a `--block-size` flag; new
volumes report the canonical 4 MiB block size.

Use `studiofs test` for the StudioFS-native mounted report. The operator test
locks the mounted parity workload to the canonical 4 MiB chunk/read shape,
streams the 8 GiB write without allocating the full file in the test process,
and emits the `mounted_write_diagnostics` gate plus `mounted_portable_profile`
for throughput, peak RSS, portable CPU/disk samples, allocator heap pressure,
known local write amplification, landing-zone use, dirty pressure, cache
pressure, pending upload bytes, and write-path backpressure:

```powershell
.\target\release\studiofs.exe test Z:\ `
  --report D:\reports\studiofs-test-8g-4m.json
```

For the performance report, treat the StudioFS side as solved when
`mounted_write_diagnostics.write_throughput_mib_per_sec >= 1000`,
`mounted_write_diagnostics.rss_target_met == true`, and
`mounted_write_diagnostics.known_local_write_amplification <= 1.20`.
Keep an external comparison run with the same one-file 8 GiB / 4 MiB IO shape,
same machine, same cache disk class, and WMI process CPU/RSS sampling on
Windows.

### Mounted Default Gate

For performance comparisons, lock the default mounted benchmark recipe to a same-host
StudioFS versus external comparison:

- Use mounted StudioFS and the mounted reference implementation unless the ticket is
  explicitly about a non-default tuning surface. If you override any knob,
  record every override in the benchmark notes.
- Run the mounted sequential recipe above on both filesystems with the same
  block size, read size, size list, concurrency, queue depth, warm-up count,
  and backing hardware. Use the sequential run to compare write throughput and
  sequential read throughput.
- Run the mounted random recipe above on both filesystems with the same
  workload shape. Use that run to compare mounted read throughput on the random
  path.
- Treat the throughput gate as `>= 90%` of the comparable reference result for
  each required phase.
- Treat the mounted memory gate as
  `mounted_memory.rss_bytes_peak <= min(2 GiB, reference_peak_rss * 1.15)`.
- Use `mounted_memory.rss_bytes_steady_state`,
  `mounted_memory.dirty_bytes_peak`, `mounted_memory.staged_bytes_peak`,
  `mounted_memory.dirty_limit_bytes`, and `mounted_portable_profile` phase /
  allocator metrics as diagnostics when the peak-RSS gate fails; they help
  distinguish hot dirty-state pressure, staged payload pressure, Rust heap
  growth, and other runtime memory growth when those samples are present.
- Treat `local_first_read_comparison` and `mounted_memory` as required
  StudioFS-side diagnostics for explaining any parity miss.

## Larger Manual Validation After The Targeted Matrix Passes

These are operator-run commands for broader confidence. They are intentionally
not part of the default focused loop.

### Workspace Suites

```bash
cargo test --workspace --all-targets -- --nocapture
```

```bash
cargo test --workspace --all-targets -- --ignored --nocapture --test-threads=1
```

### Mounted Bridge Smokes

Linux / macOS:

```bash
cargo test -p studiofs-linux-fuse mounted_ -- --ignored --nocapture --test-threads=1
```

Windows PowerShell:

```powershell
$env:STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS='1'
$env:STUDIOFS_WINFSP_TEST_MOUNT_POINT='Z:'
cargo test -p studiofs-winfsp --test mount_sanity -- --ignored --nocapture --test-threads=1
```

### Mounted Benchmark Sweep

Run the sequential, random, and writeback-heavy mounted benchmark shapes above
against the same mounted volume and archive the JSON reports.
Use [benchmark-methodology.md](./perf/benchmark-methodology.md) for the
operator-facing command choice, artifact handling, cross-platform comparison
rules, and known limits.

### Optional Reference Benchmark Sweep

If the change is explicitly performance-sensitive, rerun the same sequential
and random workload shapes against a comparable external reference mount and
record:

- block size
- read size
- concurrency
- warm/cold setup
- writeback delay or equivalent batching knobs
- observed throughput / latency
- peak RSS and steady RSS for the mounted process when available
- any semantic differences that make the comparison non-equivalent

## Metadata search gate (ADR 0021)

[Mounted metadata search](adr/0021-mounted-metadata-search.md) has separate
local, transport and native gates. These are acceptance requirements.
Local tests alone cannot establish mounted or throughput results.

| Invariant | Evidence required |
|---|---|
| Serving-view parity | Compare byte-ordered pre-order DFS with readdir and getattr for dirty sizes, deferred creates, overlay, tombstones, scratch, hidden ACLs, trash, symlinks and hardlink aliases. Confirm no payload reads, use touches or prefetch. Preserve status and barrier snapshot behavior. |
| Filtering and output | Exercise all predicates, NFC, folded lookup, bounded regex, wire rejection and raw byte round trips. Check native absolute and relative paths, NUL, JSON and JSONL including terminal stats. In the registered Find scenario on Unix, round-trip an invalid UTF-8 name through NUL output with a byte-aware assertion separate from the UTF-8 tree validator. |
| Opt-in sync state | Verify zero classifier calls for plain Find, a single sample per candidate after other filters, OR within repeated states, optional detail and no cache or payload access. Unknown must never match synced. SFS-1114 extends mounted coverage with a local file, a synced file and an injected sticky upload failure. |
| Budget and depth | Count nonmatches and aliases, skip hidden paths and prune at maxdepth. Prove exact completion versus overflow, truncated counters, warning and exit 5. |
| Cancellation and refresh | Rename between batches without replaying names. Disconnect a blocked reader, cancel and join on shutdown, verify locks are released and old transactions end. |
| Concurrency and compatibility | Hold two searches, reject a third immediately with 6, then reclaim capacity. Verify owner authentication, escape rejection, v5 collection, 0.3.3 v6 status and wait against v7, unsupported Find on v6 and mount loss with 3. |
| Performance and mounted qualification | SFS-1112 measures warm 1M traversal (target ≤5 s), memory and foreground latency. SFS-1114 requires a registered Linux FUSE and WinFSP scenario and macFUSE smoke with rebuilt binaries. |

## Headless backup gate (ADR 0022)

[Current published-tree mirror](adr/0022-headless-published-tree-mirror.md)
defines the required checks. A documentation
check or an existing mount test cannot establish headless behavior.

Use the same synthetic publications and expected byte tree on PostgreSQL
and one of Valkey or Redis OSS. Use isolated disposable controllers and
object storage, a private client home and an ordinary disposable local
directory beside the actual debug or release binary under `target/`. Use unique
fixture roots, project names and loopback ports. Run on Linux and in an
unprivileged container without a FUSE device. Use no production data.
Coordinate faults at observable boundaries with bounded waits.

| Destination | Scope of mirror checks |
|---|---|
| Local Linux, ownership-enabled macOS APFS, private Windows NTFS | PostgreSQL and Valkey on each OS. Separate [Linux Docker checks](exec-plans/backup-guide-docker.md) covered headless recovery. |
| Linux kernel CIFS mount (SMB) | Same host, both controllers. Initial copy, same-size rewrite, interruption, restart and offline hashes passed with `attribute_loss=true`. No fallback after binding. Changed mount ID refused, original identity resumed. Independent network outage and power loss unqualified. |
| Linux mounted NFS | Should work, but untested. |
| Network destinations on macOS or Windows | Unqualified. |

See [destination preflight](backup.md) before first binding. Direct FTP,
FTPS and SFTP are deferred. The detailed experiments below specify the gate
and do not imply that every fault was exercised on every destination.

| Gate | Focused experiment and required evidence |
|---|---|
| SFS-1260 read-only session | Discover, open, catch up, disconnect and reconnect. Compare head and applied batches on both backends. Trace port calls and object requests to rule out writes, leases and writer startup. Verify a persistent local backup role, no registration, slot or heartbeat, and rejection of a conflicting role, second redb owner or same-name UUID replacement. An unavailable head preserves state. Verify existing supported clients still publish normally. |
| SFS-1260 access and refresh | Check wildcard default, explicit flag over environment and restart with a changed or missing override. Reject principal switches. Distinguish root denial, inherited subtree denial, controller authentication failure and object-store authentication failure. Preserve last good state and forbid inferred deletes. Rotate object credentials and endpoint without an event. Verify read-only refresh on periodic reconcile, auth failure and endpoint failure. Accept authorized rotation only for matching UUID and storage identity. Reject unsafe fallback and inspect logs for leaks. |
| SFS-1261 published enumeration | Compare exact raw paths, bindings and ordered spans for empty directories, empty and sparse files, dirty overwrites, unpublished creates, aliases, moves, same-size rewrites and recreate. Check exclusions in ADR 0022. Inject a corrupt dentry, stale page, exhausted budget, ACL loss and rebootstrap. Require incomplete coverage and zero destructive decisions. Count controller calls to exclude per-entry remote reads. |
| SFS-1262 generation stream | Compare exact bytes for multi-object, partial-span, sparse, compressed and encrypted files under bounded buffering. Change a same-size generation between reads and retire the old object. Require a clean retry of the newest generation. Separately fault an unchanged object, integrity check and connection. Require distinct errors, no zero substitution, no automatic promotion and independent progress on another file. |
| Destination safety | Exercise missing or swapped roots, marker loss, changed filesystem identity via a test double, traversal, symlink swaps, name collisions, unmanaged entries and unsupported types. Assert an adjacent sentinel is untouched. Check independent hard-link copies, empty folders, attribute limitations and plaintext readability with StudioFS and all services stopped. |
| Commit and recovery | Interrupt before and after cursor commit, during streaming, after file sync and after atomic replacement before manifest commit. Inject full disk and replace failure. Observe only complete old or new bytes at the final path. Restart, verify pending work survives, recover owned temporaries and converge without rewriting unchanged files. |
| Reconciliation | Race an ancestor move, rename over a managed file, unlink/recreate and a busy writer against initial traversal. Drop notifications and prune the tail. Prove outage, partial or empty replies and lost authority preserve output. Restore coverage and verify only confirmed managed removals propagate, including after restart. Check lag and pending work separately and inspect redacted shutdown diagnostics. |

## External attachment gate (ADR 0024)

[ADR 0024](adr/0024-byos-attachment-contract.md) keeps activation blocked in
shipping builds. These checks cover control, read and copy paths. Setup for the ignored
tests is in the [tests guide](tests.md#external-attachments-byos).

| Invariant | Check |
|---|---|
| A refusal of any kind leaves no binding, no stored keys and no reserved name | `live_connect_refusals_leave_nothing_behind`, `attachments_live` |
| Connect never replaces an entry, and a concurrent local create or ancestor removal loses to a pending commit | `live_commit_reserves_the_slot_and_its_ancestors` |
| Peers converge on connect and disconnect without a remount on PostgreSQL and Valkey | `replicated_peers_converge_on_postgresql`, `replicated_peers_converge_on_valkey` |
| Disconnect works while the source is unreachable or the keys are gone | `live_peers_follow_connect_offline_disconnect_and_reconnect`, `live_credential_loss_and_rotation_are_reported_without_blocking_removal` |
| Reconnecting the same slot never redirects an inode or handle | `ignored_allocator_skips_projection`, `registry_same_spelling_is_scoped_by_parent_and_generation`, `live_peers_follow_connect_offline_disconnect_and_reconnect` |
| Root and child mutations fail before delete disposition, attribute changes or truncation. Read-only sync remains local | `live_projection_refuses_every_ordinary_mutation`, `live_projection_rejects_delete_disposition_before_cleanup`, `live_projection_rejects_reserved_xattr_mutations_as_read_only`, `live_projection_protects_truncation_and_keeps_read_only_sync_local`, `byos_acl_mutation_checks_the_projection_before_acl_support` |
| Handle writes including both deferred payload paths and direct ACL changes refuse before handle or metadata work | `live_projection_handle_writes_refuse_before_handle_access`, `live_projection_acl_changes_refuse_before_metadata`, `byos_async_write_checks_owner_before_constrained_eof` (Windows), `setattr_time_only_checks_write_authority_but_empty_mask_is_a_query` (macOS) |
| Mount-local refresh accepts visible folded slots on read-only live mounts and retries only within the same connection | `live_read_only_mount_serves_attachments_and_refuses_changes`, `live_projection_refresh_folds_slot_without_provider_io`, `refresh_restarts_lookup_getattr_and_enumeration_on_one_new_flight`, `repeated_refresh_restarts_lookup_but_reconnect_fences_pending_lookup` |
| Inventory, cursor and status use explicit byte or directory limits | `cursor_bounds_full_key_before_retaining_malformed_children`, `cursor_bounds_names_across_pages`, `cursor_bounds_opaque_continuations`, `inventory_key_and_scan_byte_limits`, `omission_report_limits_directories_independent_of_visit_order` |
| Detach fences pending opens, in-flight reads and warm ranges through reconnect and path reuse | `detach_during_open_stat_denies_handle`, `retirement_and_acl_block_warm_and_pending_reads`, `reconnect_fences_pending_and_warm_reads_until_verified`, `same_slot_reattach_never_redirects_pending_or_old_handle` |
| Linux keeps ordinary names attached after peer chmod and file creation. A retained descriptor still resolves, getcwd and git status succeed, and local BYOS refresh preserves the working directory | `peer_invalidation_does_not_drop_ordinary_names`, `ordinary_peer_keeps_working_directory` (Valkey, git), `two_mounts_connect_and_disconnect_over_postgres`, `two_mounts_connect_and_disconnect_over_valkey` |
| Membership and refresh invalidate the projected directory and parent. Directory access and same-inode rename preserve ordinary rules | `binding_changes_invalidate_exact_parent_and_entry`, `byos_invalidation_drops_only_added_and_removed_entries`, `byos_notify_preserves_virtual_directory_path_and_parent` (Windows), `live_windows_directory_open_with_write_rights_is_not_a_mutation`, `live_case_only_rename_carries_ancestor` |
| WinFSP retains nested paths across detach and ordinary queue overflow, retries before reattach and skips invisible parents | `byos_projected_pages_survive_detach_without_provider_or_newer_nodes`, `byos_projected_actions_follow_visibility`, `byos_projected_inaccessible_parent_is_not_a_delivery_failure`, `byos_notification_overflow_retries_retired_paths_before_replacement` and `byos_deleted_parent_is_benign_but_bad_paths_still_count` (last two on Windows) |
| Reclaim survives interrupted cleanup and an offline last detach | `restart_finishes_interrupted_reclaim_without_retired_gate`, `live_restart_reclaims_ranges_detached_while_offline`, `live_peers_follow_connect_offline_disconnect_and_reconnect` |
| Verified snapshot directories stay unavailable. Quota, tier observation, backup, snapshot, hot accounting, fsck, janitor (including GC queue lookup) and destroy leave every source counter and hash unchanged | `byos_native_snapshot_admits_only_verified_placeholders`, `byos_fixture_counts_rejected_mutations_even_if_hashes_are_unchanged`, `byos_source_separates_inventory_metadata_and_payload_calls`, `byos_maintenance_requires_coverage_before_and_after_quota`, [mounted-byos on both backends](tests.md#external-attachments-byos) |
| WinFSP refresh and declined batches preserve progress and order | `byos_refresh_cannot_restart_a_started_page`, `byos_decline_preserves_the_ordinary_prefix_at_page_boundary`, `byos_tracked_replacement_waits_for_retired_pages_and_retries` |
| Ordinary ancestor rename preserves identity. Recursive deletion and moves into Trash, Scratch or discard cannot remove the binding | `live_projection_preserves_ancestor_and_ignores_scratch_rules`, `byos_mounted_test` |
| A stalled source blocks at most four callbacks for a bounded time. Ordinary lookup, listing, create, write, rename and fsync still finish | `live_stalled_source_is_bounded_and_isolated`, `pending_list_is_shared_and_does_not_block_ordinary_io`, `byos_mounted_test` |
| Directory and stat cache limits, TTL and mount-local refresh expose completed uploads despite prior misses and listings | `ttl_and_capacity_bound_cache`, `live_projection_enumeration_bypasses_persistent_bridge_snapshots`, `byos_mounted_test` |
| Invalid or ambiguous names stay hidden. Status gives bounded examples and scans never return partial results | `collisions_cross_pages`, `invalid_names_count_once_across_provider_pages`, `live_projection_omissions_identify_candidates_and_reasons`, `live_projection_omission_samples_are_bounded_and_replaced_on_rescan`, `bounded_scan_never_exposes_partial_inventory`, `oversized_byos_inventory_reports_efbig` |
| Keys never reach replies, status, errors or logs | `byos_gate_authenticates_and_never_echoes_input`, `byos_credentials_come_from_one_source_and_never_reach_errors`, `byos_mounted_test` |
| PostgreSQL and Valkey recheck lease, effective access, duplicate receipts, retirement and unchanged ordinary head | `pg_engine::byos::tests::postgres_contract`, `redis_engine::byos::tests::valkey_contract` |
| A writer that loses a reply or restarts with a held edit cannot undo a newer peer removal or rename. Hard-link counts stay consistent. A stale H or R retries ordinary publication and invalidates a tier sample. | `publication_pg_*` and `publication_valkey_*` in [attachments_live](../crates/studiofs-meta/tests/attachments_live.rs) |
| A held Scratch demotion preserves the peer tree. Held Trash moves and restores stay private. Directory link counts exclude held operations. | Both adapters in `attachments_live` with `review_scratch`, `review_retained`, `review_links` and Linux FUSE in `byos_fence_test` |
| A split request cannot acknowledge a later identical ACL edit. Draft classification survives prune and restart. | `review_split`, `quarantine_local_only_draft_survives_prune_restart_and_foreign_apply` |
| A held ancestor blocks descendants and both parents. Barriers account for captured files and the finalization boundary. | `review_ancestor`, `barrier_quarantine_reports_captured_file_and_bytes`, `barrier_requires_later_finalize_even_if_initial_cursor_passed` |
| Completed intervals survive restart and can be pruned without acknowledging a held path or a second identical edit. | `quarantine_sparse_completion_is_durable_and_prunable`, `quarantine_replay_acknowledges_only_the_first_identical_copy` and [Linux client barriers](../crates/studiofs/tests/byos_fence_test.rs) |
| A change between authorization and commit forces new evidence. Ordinary create and attach have a single winner | `attachments_converge_on_*`, `protected_publication_on_*` in [attachments_live](../crates/studiofs-meta/tests/attachments_live.rs) |
| The losing peer retains dependent edits after reopen and retirement while independent work publishes | `protected_publication_on_postgresql`, `protected_publication_on_valkey` |
| Published Linux clients retain ordinary access, then fail admission and publication after explicit activation | [byos_fence_test](../crates/studiofs/tests/byos_fence_test.rs) with verified releases and disposable loopback services |
| The CLI drives the same contract through two FUSE mounts | `byos_mounted_test` |
| Seeking across chunks or to EOF fetches only bounded ranges. Warm hits issue no payload GET. After a peer reads an ordinary marker, only its keys have been added to the primary inventory | `reads_and_copies_over_postgres`, `reads_and_copies_over_valkey` |
| Every hit checks access and generation. Concurrent readers share a fetch within one mount and the dedicated disk budget is bounded | `shared_projected_sync_open_and_warm_permissions`, `shared_projected_retire_and_replace`, `overlapping_flight_and_retirement`, `live_range_budget_is_five_percent_with_floor_and_ceiling`, `restart_evict_and_shrink` |
| An overwrite restarts a whole VFS read across warm and cold chunks. Restart rechecks size and EOF and refuses a full-body range reply | `replacement_discards_both_cold_and_warm_chunks`, `version_id_alone_separates_warm_ranges`, `replacement_recomputes_eof`, `replacement_rejects_full_body_without_cache_admission` |
| Concurrent readers share failed conditions and refreshed requests. Lagging HEAD, repeated replacement and the whole read have bounds | `failed_condition_reaches_every_waiter_without_another_get`, `replacement_shares_refresh_and_payload_among_readers`, `replacement_survives_one_lagging_head`, `lagging_head_cannot_restore_warm_bytes_after_an_exhausted_read`, `revalidation_skips_disk_and_older_flights_then_reuses_the_fill`, `replacement_exhaustion_is_a_blocking_io_error`, `replacement_deadline_includes_first_get_and_refresh` |
| A denied or deleted object cannot invalidate a different key or erase the skipped-name report. An exhausted read cannot use stale EOF or old disk hits | `isolated_rejections_preserve_healthy_stat_listing_and_reads`, `isolated_rejected_head_fences_old_disk_hits`, `isolated_exhausted_read_cannot_confirm_stale_eof` |
| Readers crossing refresh retry within their own deadline. Local cancellation or a stale owner never becomes a provider failure | `isolated_refresh_restarts_shared_ranges_for_both_readers`, `isolated_cancelled_leader_has_one_successor`, `isolated_foreign_refresh_does_not_spend_replacement_retries`, `isolated_timeout_waiting_on_another_reader_preserves_health` |
| An object-level denial leaves credentials unchanged. Throttling and capacity exhaustion return IO errors to blocking callers | `isolated_object_denial_does_not_reject_credentials`, `isolated_throttling_is_a_blocking_io_error`, `live_stalled_source_is_bounded_and_isolated`, `saturated_cache_rejects_new_work_and_retries_transient_errors` |
| A refresh can restart while suspension, reconnect, retirement and revoked access fence delivery. Old chunks age out under pressure | `replacement_fences_refresh_and_reconnect_during_head`, `refresh_between_ranges_restarts_without_a_spurious_missing_object`, `replacement_head_rechecks_access_and_retirement`, `replacing_identical_bytes_evicts_the_old_version_under_pressure` |
| Linux held descriptors follow an ETag-only key through warm expiry, growth, shrinkage, empty replacement and re-upload. Check errno and status. One split system call can contain bytes from successive FUSE requests | `replacement_over_postgres`, `replacement_over_valkey`, `replacement_missing_invalidates_warm_bytes_and_allows_reupload`, `replacement_head_failure_preserves_error_kind` |
| Destructive opens stop at the root, even on a cold path. Delete disposition protects tracked ancestors during suspension | `live_mutating_windows_paths_stop_at_the_attachment`, `live_unverified_metadata_suspends_and_recovers_the_same_root`, `byos_open_refuses_destructive_dispositions_but_allows_delete_access` (Windows) |
| External writes, allocation and reparse changes fail before WinFSP shortcuts. Repeated enumerations bypass directory snapshots | `byos_live_binding_refuses_shortcuts_and_bypasses_directory_snapshots` (Windows) |
| Rename bookkeeping checks both operands before lookup. Every nonempty Darwin setattr_x mask requires write authority | `live_rename_bookkeeping_never_looks_up_external_targets`, `byos_writable_mount_refuses_rename_and_both_setattr_callbacks` and `setattr_x_unparsed_bits_require_write_authority` (macOS) |
| A page cannot yield a continuation that would overflow the next encoded request URI | `encoded_continuation_must_fit_the_next_request_uri` |
| Projected opens bypass file-data caching even under forced kernel policy. Ordinary handles keep their policy | `byos_file_data_bypasses_even_forced_kernel_cache`, `kernel_cache_policy_keeps_read_only_open_cache`, `byos_file_data_forces_direct_io_even_without_keep_cache` (macOS), `byos_file_data_bypasses_healthy_read_only_cache` (Windows) |
| Read-only append opens allow reads and reject writes. Write-capable file opens fail. Ordinary copies, including preserved modes, and nearby proxy files publish to a second mount and survive disconnect. Moves in either direction fail | `shared_projected_open_errors`, `byos_file_mode_allows_editing_preserved_copies_only`, `reads_and_copies_over_postgres`, `reads_and_copies_over_valkey` |

The two `reads_and_copies` cases use Linux FUSE, a counting S3 fixture and a
separate real primary object store. They need GNU cp and mv, rsync and Python
3.10+ with splice support. They check private read-only mappings and expect
shared mapping to return ENODEV by default. With libfuse 3.13 or later and a
supporting kernel, repeat with `STUDIOFS_FUSE_DIRECT_IO_MMAP=1` to require
both mapping types to return current bytes. Native macFUSE and WinFSP
behavior needs separate qualification on those platforms.

## Tier policy gate (ADR 0023)

[Manual tier policy](adr/0023-manual-tier-policy.md) is a contract.
[SFS-1242](sfs-1242-provider-qualification.md) supplies limited disposable
provider evidence. The following are required checks, not completed Stage A
acceptance. Use synthetic fixtures. See the [scoped Linux worker checks](exec-plans/sfs-1255-mounted.md) for explicit opt-in.

| Gate | Evidence required |
| --- | --- |
| Policy and traversal | Exercise file assignment, directory inheritance, reset, recursion preserving explicit descendant selections, stable existing children, rename replacement, aliases, ACL denial, skipped subtrees, budget truncation, cancellation and resume under concurrent changes. |
| Identity and protection | Resolve only published canonical fragments. Test shared slices, hot conflicts, retained snapshots, old untagged writes, dirty data, stale generations and policy changes in flight. Preserve payload identity, snapshot reads, unlink, janitor and GC behavior. |
| Backend parity | Run the same two-client cases on PostgreSQL and Valkey with supported old and new writers. Check ordinary mount, remount, read, write and delete, policy survival across restart, replay, checkpoint and dump/load, missed notifications, stale revision rejection and unsupported tier versions. |
| Mounted diagnostics | Negotiate with v5, v6 and v7 mounts and clients in both directions. Preserve supported legacy operations and reject unsupported tier requests before sending a new wire tag. |
| Provider isolation | Verify unconfigured behavior, supported fresh classes, tag preservation, conflicting writers, rule drift, size thresholds and unsupported archive or migration requests. Prove no operator rule mutation, direct destination access or source deletion by StudioFS. |
| Read and restore | Use rebuilt native clients and registered mounted scenarios. Compare exact encrypted full and range reads with warm and cold caches before and after transition, during restore, after renewal and through actual expiry. Exercise timeouts, outage, partial failure and late completion. |
| Accounting STOP | Compare per-key HEAD against LIST, controlled destination isolation and independent restore-expiry evidence. Reconcile duplicate pages, mixed fragments, compressed lengths, shared references and concurrent old writes. Require unknown totals on gaps and no capacity claims. |
| Automatic gate | Reject activation while unqualified. Verify no automatic cold writes, whole-file recall on one-off demand, hard write admission or change to logical quota. Check fenced takeover, soft-band hysteresis, reservations and selective recall on both controllers. |
