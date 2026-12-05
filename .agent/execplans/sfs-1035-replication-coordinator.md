# Extract Common Replication Coordinator, Event Projection, and Bounded Replay (SFS-1035)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds.

This document is maintained in accordance with `.agent/PLANS.md` from the repository root (`E:\dev\studiofs-cli`).

## Purpose / Big Picture

StudioFS uses a local-first metadata architecture: every mounted client serves foreground filesystem metadata from a local `redb` database while synchronizing deltas and checkpoints with a shared metadata backend. Today, all backend-independent replication orchestration—local journal projection, conflict reconciliation, durable cursor advancement, bounded event batching, retained-trash lifecycle orchestration, client session heartbeats and single-flight refresh, allocator window management, and S3 credential refresh notifications—lives inside `crates/studiofs-meta/src/pg_engine/` alongside PostgreSQL SQL statements and `tokio_postgres` transport code.

After this change, all backend-independent replication logic lives in a new backend-neutral module `crates/studiofs-meta/src/shared_metadata/replication/` that compiles without any `tokio_postgres`, `postgres_types`, SQL strings, or `pg_engine` imports, driven through the SFS-1034 port traits in `crates/studiofs-meta/src/shared_metadata/ports.rs`. `PgMetaEngine` keeps only PostgreSQL transport, SQL, schema/migration, snapshot, janitor, and lock-worker plumbing, implementing the shared metadata port traits via a PostgreSQL adapter and delegating replication, projection, replay, session lifecycle, allocator runtime, retained-trash orchestration, and S3 credential refresh to the common module with unchanged observable behavior.

A contributor can verify this outcome by confirming zero `tokio_postgres`, `postgres_types`, SQL, or `pg_engine` references inside `crates/studiofs-meta/src/shared_metadata/replication/`, building `studiofs-meta` cleanly with `cargo check` and `cargo clippy --all-targets -- -D warnings`, and running the existing `studiofs-meta` unit tests covering `remote_apply`, `replication_backlog`, `metadata_paging`, `client_session_leases`, `inode_allocator`, `lifecycle`, `runtime`, and `shared_metadata`.

## Progress

- [x] (2026-12-05 08:45Z) Audited `crates/studiofs-meta/src/shared_metadata/` (SFS-1034 ports, types, errors, capabilities) and `crates/studiofs-meta/src/pg_engine/` modules (`remote_apply.rs`, `local_state.rs`, `replication_flush.rs`, `metadata_sync.rs`, `metadata_io.rs`, `client_sessions.rs`, `retained.rs`, `inode_allocator.rs`, `lifecycle.rs`, `replication_api.rs`, `pg_engine.rs`).
- [x] (2026-12-05 08:47Z) Verified clean baseline compilation with `cargo check -p studiofs-meta --all-targets`.
- [x] (2026-12-05 08:54Z) Milestone 1: Added narrow `SharedRetainedAuthorityPort` to `shared_metadata/ports.rs` and created `shared_metadata/replication/` foundation (`local_state.rs`, `remote_apply.rs`, `batching.rs`), deleting `pg_engine/remote_apply.rs`.
- [x] (2026-12-05 09:03Z) Milestone 2: Extracted backend-neutral `sessions.rs`, `allocator.rs`, `retained.rs`, and `s3_credentials.rs` into `shared_metadata/replication/` and wired `PgMetaEngine` through `pg_engine/shared_adapter.rs`.
- [x] (2026-12-05 09:10Z) Milestone 3: Extracted backend-neutral flush orchestration, policy-epoch negotiation & retry, frozen-target catch-up, and bounded replay state machine into `shared_metadata/replication/coordinator.rs`, wiring `metadata_io.rs`, `metadata_sync.rs`, `lifecycle.rs`, and `replication_flush.rs` through `SharedEventLogPort`.
- [x] (2026-12-05 09:20Z) Milestone 4: Ran full validation suite (`cargo fmt --all -- --check`, `cargo check -p studiofs-meta --all-targets`, `cargo clippy -p studiofs-meta --all-targets -- -D warnings`, 444 focused unit tests + 4 live PostgreSQL integration tests, grep audit for zero PG/SQL imports, `git diff --check`) — all passed.
- [x] (2026-12-05 09:53Z) Review Remediation (Findings 1–8): Restored lossless `MetaError` <-> `SharedMetadataError` round-trip classification (`UpgradeRequired`, `ProtocolRejected`, `NeedsMigration`, `RepairRequired`, `PayloadObjectFenced`, `RetainedAuthorityRejected`, generic `Storage`, checkpoint/format errors), restored undecodable-policy heartbeat compatibility at epoch 0, restored `RepeatableRead` + `check_volume_read_policy` + exclusion retry in `shared_retained_content_epochs_via_ports`, added `race_cancel` across all 21 `PgSharedMetadataAdapter` port methods, unified `read_head_state` into one query with real freshness counters, delegated `SharedVolumeSettingsPort` CAS & S3 updates to `pg_engine/volume_settings.rs`, restored `ensure_publishable` epoch-check retry budget in `coordinator.rs`, deduplicated client-slot and session SQL, and added round-trip + backend-neutral in-memory tests. Re-validated with `cargo fmt`, `cargo check`, `cargo clippy -- -D warnings`, 25 `shared_metadata` unit tests, 496 `pg_engine` unit tests, and 9 live PostgreSQL integration tests — all passed.

- [x] (2026-12-05) Reproduced both pooled-connection lifecycle findings with focused live PostgreSQL tests before changing production code. Made pooled connection release explicit, unified the adapter and CLI settings transaction, and added coordinator coverage for transient policy-read errors and independent negotiation and publication-fence retries.
- [x] (2026-12-05) Passed formatting, diff, check, and Clippy gates. The focused `shared_metadata` run passed 27 tests, the `pg_engine` run passed 496 tests with 244 ignored, and exact-name live PostgreSQL runs passed 18 tests, including both regressions and the frozen-target and replay-gap catch-up cases.
- [x] (2026-12-05) Reproduced the final review findings before editing production code. Restored the live session check and shared retry budget for encoding negotiation. Bound pool checkout and command execution by the same adapter deadline.
- [x] (2026-12-05) Passed final formatting, diff, compilation, and Clippy gates. Passed 27 shared metadata tests, 496 PostgreSQL engine unit tests with 245 ignored, and all 19 named live PostgreSQL cases listed below.

- [x] (2026-12-05) Reproduced a stale publication token advancing the settings revision and writing an event batch on PostgreSQL. Both settings ports now check the caller's fence inside their write transaction. The initial focused regression passed after the fix.
- [x] (2026-12-05) Moved flush scheduling, local journal selection and acknowledgment, bounded replay and atomic redb page application, allocator bootstrap retry, and reconnect policy decisions into shared replication. Restored the replay query from the base branch, reused the session stamp classifier, and restored separate PostgreSQL checkout and command budgets under the port deadline.
- [x] (2026-12-05) Passed formatting, diff, check, and Clippy gates. The final `shared_metadata` filter passed 27 tests. The final `pg_engine` filter passed 497 tests with 246 ignored. The replication dependency scan found zero PostgreSQL or SQL references.
- [x] (2026-12-05) Passed all 39 exact-name PostgreSQL cases below after the coordinator extraction. After strengthening the settings coverage and making the supplied CAS fence a required argument, reran the three exact settings-port cases on the final build. All three passed, including rollback before the conflict result and successful S3 rotation with a valid fence.
- [x] (2026-12-05) Reproduced both CI failures from run 47509998935 at HEAD `a3be2aab`. Added focused red tests for PostgreSQL storage error text, compatible checkpoint selection, persisted session expiry, and the local backend's session capability profile.
- [x] (2026-12-05) Addressed the CI and Kilo findings in PR #1119. Fixed public rustdoc links, preserved PostgreSQL storage diagnostics, reused compatible checkpoint selection, returned the server's lease expiry, consumed event rows during snapshot replay, and resolved session capabilities and baseline requirements using the selected backend.
- [x] (2026-12-05) Passed the crate quality gates and focused unit tests, all 65 exact-name PostgreSQL cases, and the five-case PostgreSQL rerun on the final replay build.
- [x] (2026-12-05) Addressed the second Kilo round on PR #1119. Reproduced the oversized child-purge group defect with two red unit tests (one oversized member, oversized group total): only `17..18` of the `17..21` group was rejected. Batch splitting now reports the whole projected group span, and the flush handler rejects every local sequence in that span in one ledger update. The PostgreSQL head port now reports `policy: None` for a missing `volume_protocol` row. Passed fmt, diff, doc, check, Clippy, `cargo test -p studiofs-meta --tests` (1205 lib, 2 + 3 + 3 integration), and 16 exact-name ignored PostgreSQL cases.

## Surprises & Discoveries

- Observation: `crates/studiofs-meta/src/pg_engine/remote_apply.rs` (3,290 lines) has only three references to `tokio_postgres::Row` (`decode_foreign_batch`, `apply_event_rows`, `decode_event_rows`), and `local_state.rs` and `replication_flush.rs` have zero direct `tokio_postgres` or SQL references.
  Evidence: `rg -c "tokio_postgres|postgres_types|with_postgres_client|PgConnectionPool|sql::|SELECT |INSERT |UPDATE |DELETE |pg_advisory|classify_pg_error"` reported 3 matches in `remote_apply.rs` and 0 in `local_state.rs` and `replication_flush.rs`.
- Observation: `crates/studiofs-meta/src/shared_metadata/ports.rs` already defines `SharedEventLogPort`, `SharedVolumeBootstrapPort`, `SharedSessionPort`, `SharedAllocatorPort`, and `SharedVolumeSettingsPort`, but does not yet include a read-only port for listing/querying `trash_entry_authority` records needed by `run_retained_lifecycle_once` and `losing_retained_terminal_records`.
  Evidence: Inspection of `crates/studiofs-meta/src/shared_metadata/ports.rs` lines 1-390.
- Observation: Local pre-contact publication rejections (`EventTooLarge`, `SetVolumeSettings`, local durability fence failure) must return before invoking `record_remote_operation_result`; otherwise `record_remote_operation_result` clears `remote_format_validated` and forces subsequent oversized events in the same backlog drain to attempt remote re-validation instead of failing locally with `EventTooLarge`.
  Evidence: Caught by 5 unit tests in `pg_engine::tests::replication_backlog` (line 407) and fixed by scoping `record_remote_result` inside `coordinator::publish_projected_event_batches_via_port` strictly to the remote phase after `local.sync_local_metadata()`.
- Observation: `pg_engine::metadata_io::tests` asserts the exact prefix `"postgres replay state has invalid cursor ..."` from `validate_replay_cursor_against_floor`.
  Evidence: Passing a `backend_label: &str` parameter into `coordinator::validate_replay_cursor_against_floor` keeps `coordinator.rs` backend-neutral while preserving PostgreSQL's exact error message.
- Observation: All four canonical retained-authority rejection messages contain semicolons (`;`), which `RedactedBackendMessage::new` strips. Passing retained rejections through `RedactedBackendMessage` broke `is_retained_publication_rejection`.
  Evidence: Introducing typed `RetainedAuthorityRejection` variants in `PublicationFenceReason::RetainedAuthorityRejected` preserves byte-identical rejection messages and `is_retained_publication_rejection` without weakening `RedactedBackendMessage` redaction.
- Observation: `VolumeProtocol::decode` returns `MetaError::UpgradeRequired(VolumeProtocolUnknown)` or `MetaError::RepairRequired` on undecodable/inconsistent policy rows; converting those back to `PolicyValidation::Incompatible` in `validate_volume_protocol_via_port` restores `main`'s behavior where background heartbeats stay alive at epoch 0 while publication is refused.
  Evidence: Verified by `shared_metadata::tests::validate_volume_protocol_undecodable_policy_registers_at_epoch_zero` and live PG `client_session_leases_validate_policy_epoch_and_role_capabilities`.
- Observation: Cancellation after PostgreSQL opened a pooled transaction left the discard count at 0. A stale volume-settings CAS also returned while its transaction still held the settings row lock.
  Evidence: Both live regression tests failed before the fixes. The pool test observed `left: 0, right: 1`. The CAS test used an independent `FOR UPDATE NOWAIT` probe while the original connection driver could not run, and reported `CAS must finish rolling back before returning a revision conflict`.
- Observation: The quality job runs `cargo doc --workspace --no-deps` with `RUSTDOCFLAGS=-Dwarnings`. Its crate-scoped reproduction failed on a public link to the private retained coordinator. On live PostgreSQL, the injected abort came back as `Storage("shared metadata operation failed")` instead of including `sqlstate=40001`.
- Observation: A volume with baseline checkpoint `2`, compatible encoding `6`, and unsupported encoding `8` returned `2` from the head port. A backend trigger that shifted the persisted expiry by one hour exposed the use of the client clock. The local backend capability test saw the PostgreSQL payload GC schema component.

## Decision Log

- Decision: Reject an oversized retained child-purge group as one unit. `split_projected_event_batches` reports the projected span `start..start + group_len` for both an oversized member and an oversized group total, and `LocalJournal::flush_pending_claimed_batch` maps every index in the span to its local sequence and calls `reject_local_event_ranges` once. A single event still reports a one-element span, so its rejection is unchanged.
  Rationale: Rejecting one member left the rest selectable; the next projection no longer recognized the group, so its mutations could publish without the retained receipt fence. This fixes behavior that predates the extraction.
  Date/Author: 2026-12-05 / Claude
- Decision: In the PostgreSQL `read_head_state` port, report `policy: None` when the left-joined `volume_protocol` row is missing (epoch and requirements both NULL), after still checking the volume format. A partial row still fails as `ProtocolRejection::Missing`. Keep `read_event_page` identical to `main`, which fails with `Missing`.
  Rationale: This matches `read_volume_protocol`. `read_head_state` has no mounted PostgreSQL caller; only its ignored adapter test calls it, so mounted behavior is unchanged.
  Date/Author: 2026-12-05 / Claude
- Decision: Reuse the compatible checkpoint expression in the PostgreSQL head port, with the existing baseline fallback when the optional encodings table is absent. Keep baseline publication state and freshness counters tied to the baseline slot.
- Decision: Preserve PostgreSQL storage diagnostic punctuation through the existing redacted message boundary. Keep credential screening for classified PostgreSQL storage messages and the strict redaction constructor for external text.
- Decision: Pass backend identity into the session manager and read and write the lease expiry using the existing PostgreSQL session statements. Consume owned driver rows during conversion and release encoded replay rows before applying decoded events.
- Decision: Keep the libtest multi-filter command and the missing-policy replay classification. The command passes its filters after `--`, and missing policy is classified identically to `main` in `metadata_sync.rs`. Partial rejection of oversized child-purge groups was first deferred as pre-existing on `main` (`metadata_io.rs`); it is now fixed in the shared coordinator (see the later oversized child-purge group decision).
- Decision: Place the backend-neutral replication coordinator under `crates/studiofs-meta/src/shared_metadata/replication/` (exposed via `crates/studiofs-meta/src/shared_metadata/replication.rs`) and delete `crates/studiofs-meta/src/pg_engine/remote_apply.rs` rather than keeping a duplicate.
  Rationale: Directly fulfills SFS-1035 acceptance criteria ("no second implementation of conflict resolution is introduced; move, don't duplicate; delete the old copy") and groups the coordinator cleanly beside the SFS-1034 port traits it consumes.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Add a narrow `SharedRetainedAuthorityPort` trait (with two methods: `list_retained_authority` and `read_retained_authority_receipts`, no default bodies) to `crates/studiofs-meta/src/shared_metadata/ports.rs`.
  Rationale: `run_retained_lifecycle_once` and `losing_retained_terminal_records` require reading shared retained-entry authority records without SQL. Adding a narrow two-method trait with no default bodies preserves `ports.rs` fail-closed rules and avoids broadening `SharedEventLogPort`.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Keep all local redb counter keys byte-identical (`pgLastAppliedBatchVersion`, `pgLastAppliedNamespaceBatchVersion`, `pgClientSlotPlusOne`, `retainedRestoreOwner`, `pgRedbRepairLocalGraphRecoveryPending`, `pgRedbRepairSelfReplayEnd`, `pgPublicationDurabilityFence`, `pgFreshClientPending`, `pgInodeCurrentWindow*`, `pgInodePrefetchedWindow*`, and legacy counter names) and define them in `shared_metadata::replication::local_state`, re-exporting from `pg_engine` so existing callers and 0.2.5/0.2.6 caches remain 100% compatible.
  Rationale: Required by the persisted-format compatibility contract (`docs/persisted-format-compatibility.md`) and SFS-1035 non-negotiable constraints.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Keep PostgreSQL-specific transaction plumbing (`PgConnectionPool`, `PgRemoteRuntime`, `PgBackgroundWorkers`, `PgMetaEngine::open_with_options` startup schema validation, `snapshot_*`, `janitor.rs`, `lock_leases.rs`, `lock_workers.rs`, `metadata_notify.rs`, `checkpoint_coordinator.rs`, `event_log_pruning.rs`, `format_upgrade.rs`, `volume_protocol.rs` SQL, `volume_settings.rs` SQL, `PublicationSession` transactional CLI helper, and `seed_retained_authority` for `studiofs load`) in `pg_engine/`.
  Rationale: Those modules are PostgreSQL transport, DDL/SQL, or owned by sibling extraction issues (SFS-1036 for checkpoints/pruning, SFS-1037 for cross-client file locks). Keeping them in `pg_engine/` avoids scope creep and behavior risk.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Add minimal backend-neutral typed variants to `SharedMetadataError` (`UpgradeRequired`, `ProtocolRejected`, `NeedsMigration`, `RepairRequired`, `InvalidCheckpointDescriptor`, `UnsupportedCheckpointEncoding`, `InvalidFormatConfig`, `Storage`) and typed `RetainedAuthorityRejection` inside `PublicationFenceReason::RetainedAuthorityRejected` so every PostgreSQL `MetaError` round-trips with unchanged classifiers and user-visible text while keeping secrets redacted.
  Rationale: Prevents lossy `Integrity -> Serialization` fallback from breaking `is_volume_read_policy_rejection`, `is_retained_publication_rejection`, `PAYLOAD_PUBLICATION_FENCED`, and `PgSyncFailure::from_error`.
  Date/Author: 2026-12-05 / Antigravity
- Decision: Use `SharedEventLogPort::validate_publication_session` when encoding negotiation rejects a batch. The PostgreSQL adapter reuses the session stamp and rolls back before releasing the pooled connection.
  Rationale: A current epoch is compatible with an expired lease or an advanced fencing token. As on `main`, a live session at the current epoch returns the negotiation error, and inactive or stale sessions use the same one-retry budget as batch publication.
  Date/Author: 2026-12-05 / Codex
- Decision: Race adapter calls against the absolute port deadline and check the deadline again immediately after pool checkout.
  Rationale: Time spent waiting for the pool counts against the caller's deadline. The second check covers a checkout that becomes ready in a poll as the deadline elapses. Engine commands outside the shared adapter keep their existing pool and command timeouts.
  Date/Author: 2026-12-05 / Codex
- Decision: Return pooled PostgreSQL connections to idle explicitly after a successful command. Discard a checked-out connection when its command future is dropped.
  Rationale: Adapter cancellation can drop a command while a query or transaction is in flight. The sole production checkout site can release a healthy connection after it receives a successful result.
  Date/Author: 2026-12-05 / Codex
- Decision: Share the transaction that opens a publication session between CLI settings updates and the shared-settings adapter. Wait for rollback before returning a revision conflict. Mounted updates retain their managed-session fencing and share the same settings CAS and SQL.
  Rationale: A revision conflict is a successful port response. PostgreSQL must release its row lock before the connection can return to idle.
  Date/Author: 2026-12-05 / Codex
- Decision: Defer `CutoverRefused` detail redaction in `meta_error_to_shared` to the SFS-1034 scope.
  Rationale: The mapping predates this coordinator extraction. The re-review remediation covers pooled connection lifecycle and focused regression coverage.
  Date/Author: 2026-12-05 / Codex

- Decision: Borrow the existing redb journal state and locks through `LocalJournal`. Move journal selection, durable acknowledgment, flush recovery, and page application into shared replication. Supply PostgreSQL I/O, diagnostics, and worker controls from the adapter.
  Rationale: This preserves the order of the replication lock, local-position lock, pending-state lock, and open-inode registry. A replay page commits its serving state and cursors in the same redb transaction. The original counter keys and conflict resolver are reused.
  Date/Author: 2026-12-05 / Codex
- Decision: Move startup target capture, bounded page draining, and the recovery decision into the coordinator. Keep checkpoint import and rebootstrap internals in PostgreSQL for SFS-1036, along with pruning. Keep file lock leases in PostgreSQL for SFS-1037. Keep the PostgreSQL mount's post-target activation in its lifecycle wiring because it publishes the mount-specific authority state and clears the fresh-client marker only after slot and allocator activation.
  Rationale: The replay coordinator can request a preserving checkpoint import without owning checkpoint storage or publication. Post-target activation still uses the shared allocator retry and keeps its existing marker and authority ordering.
  Date/Author: 2026-12-05 / Codex
- Decision: Stamp the caller's session for both settings port transactions and pin the metadata row while validating the requested format, maximum write requirement, and publication epoch. Use the original short-lived publication session for direct CLI settings changes and preserve managed-session behavior in the mounted settings path.
  Rationale: The epoch can change while the request waits for the settings row. The locked epoch check also covers S3-only patches that never bump the event-log head.
  Date/Author: 2026-12-05 / Codex
- Decision: Give engine-originated port calls the configured pool checkout timeout plus command timeout. Keep the adapter's absolute deadline, post-checkout guard, and independent command cap. Leave replay-page queries on the original projection and use the freshness projection only to read head state.
  Rationale: Checkout can consume its own wait budget without taking time away from the command, subject to the existing 24-hour shared context limit. Replay skips freshness work on each page.
  Date/Author: 2026-12-05 / Codex

## Outcomes & Retrospective

All SFS-1035 objectives were achieved:

- Created `crates/studiofs-meta/src/shared_metadata/replication.rs` with 8 backend-neutral submodules (`local_state.rs`, `remote_apply.rs`, `batching.rs`, `sessions.rs`, `allocator.rs`, `retained.rs`, `s3_credentials.rs`, `coordinator.rs`).
- Deleted `crates/studiofs-meta/src/pg_engine/remote_apply.rs` (zero duplicate conflict-resolution implementations).
- Added narrow `SharedRetainedAuthorityPort` (2 read-only methods, no default bodies) to `crates/studiofs-meta/src/shared_metadata/ports.rs`.
- Added `crates/studiofs-meta/src/pg_engine/shared_adapter.rs` (`PgSharedMetadataAdapter`) implementing `SharedVolumeBootstrapPort`, `SharedEventLogPort`, `SharedSessionPort`, `SharedAllocatorPort`, `SharedVolumeSettingsPort`, and `SharedRetainedAuthorityPort` over PostgreSQL.
- Verified zero `tokio_postgres`, `postgres_types`, `pg_engine`, or SQL strings inside `crates/studiofs-meta/src/shared_metadata/replication.rs` and `crates/studiofs-meta/src/shared_metadata/replication/` (grep exit code 1).
- All 444 focused unit tests and 4 focused live-PostgreSQL integration tests passed, with `cargo fmt --all -- --check`, `cargo check -p studiofs-meta --all-targets`, `cargo clippy -p studiofs-meta --all-targets -- -D warnings`, and `git diff --check` all exiting 0.
- Remaining ignored PostgreSQL integration tests (full ignored suite) were intentionally not run per repository policy; 4 representative live-PG smoke tests covering reachability, replay paging, client session leases, and retained trash conflict resolution passed against the local `.env` PostgreSQL instance.

Plan revision note (2026-12-05): Updated `Progress`, `Surprises & Discoveries`, and `Outcomes & Retrospective` after completing Milestones 1–4 and validation.

The re-review run confirmed that cancellation discards the active connection while successful commands still reuse a connection. It also confirmed that a stale CAS releases the PostgreSQL row lock before returning. The final review regressions reproduced an unchanged-epoch session loss with zero refreshes (`left: []`, `right: [1]`) and a one-slot checkout whose caller only completed via the test's outer timer (`Err(Elapsed(()))`). The updated coordinator tests cover a live session with zero refreshes, a lost token at the same epoch with one refresh, and a stale epoch that consumes the single retry even if the subsequent publication is fenced. The live PostgreSQL tests cover lease expiry during an unchanged policy and a settings CAS that reaches its deadline while the sole pool slot is still held.

The CI and Kilo follow-up restored the injected serialization-abort diagnostic
and verified exact checkpoint and session-expiry values against PostgreSQL.
Snapshot replay now releases each driver row during conversion and the encoded
rows before applying decoded events. The supported driver decodes bytea into an
owned buffer, so the review verified ownership and replay behavior without a
peak-memory measurement.

## Context and Orientation

The workspace root is `E:\dev\studiofs-cli`. The target crate is `crates/studiofs-meta`.

Key existing files in `crates/studiofs-meta/src/`:

- `shared_metadata.rs` and `shared_metadata/{ports,types,error,capabilities,diagnostics,tests}.rs`: SFS-1034 backend-neutral port traits and domain types (`SharedEventLogPort`, `SharedVolumeBootstrapPort`, `SharedSessionPort`, `SharedAllocatorPort`, `SharedVolumeSettingsPort`, `RemoteCallContext`, `ReplayPage`, `ReplayedEventRow`, `PublishEventBatchRequest`, `PublishEventBatchResponse`, `EncodedEventBatch`, `EncodedEvent`, `PublicationFence`, `SessionLease`, `PayloadUploadWatermark`, `AllocatorNamespacePair`).
- `pg_engine.rs`: `PgMetaEngine` struct definition, local counter constants, sync lifecycle state machine, `refresh_shared_s3_format_info`, `open_with_options`, and `mutate_with_hint`.
- `pg_engine/remote_apply.rs`: `RemoteApplyCoordinator`, `HiddenWindowProjection`, `VisibleWindowProjection`, `OverlayConflictSets`, `RecentFlush`, `DecodedReplayBatch`, `RemoteReplayApplyContext`, `RemoteReplayApplyOutcome`, `RemoteReplayExecution`, and `validate_event_batch_client`.
- `pg_engine/local_state.rs`: `LocalEventRange` interval algebra (`merge_local_event_ranges`, `subtract_local_event_ranges`, `flushed_event_seq_for_progress`), lock acquisition helper (`lock_with_replay_execution`), and local cursor persistence helpers.
- `pg_engine/replication_flush.rs`: local event window tracking, flush claiming, `PendingServingReplay`, repair recovery helpers, and `flush_pending_claimed_batch` / `flush_due_pending`.
- `pg_engine/metadata_sync.rs`: `frozen_sync_target_version`, `pull_foreign_events_locked_to_target`, `apply_replay_page_atomically_locked`, `pull_and_reconcile_foreign_events_locked`, and `record_metadata_sync_result`.
- `pg_engine/metadata_io.rs`: PostgreSQL SQL execution for `push_projected_event_log_batch_locked`, `query_foreign_event_page`, `projected_child_purge_group_len`, `split_projected_event_batches`, and bootstrap checkpoint reads.
- `pg_engine/client_sessions.rs`: `SessionOwner`, `SessionLease`, `ClientSessionState`, single-flight refresh with `RefreshMode`, `StampError`, `HeartbeatError`, `PolicyValidation`, and PostgreSQL SQL for `client_sessions`.
- `pg_engine/retained.rs`: `publication_digest`, `is_retained_publication_rejection`, `RetainedLifecycleSweep`, `run_retained_lifecycle_once`, `finalize_deferred_orphans_batch`, `losing_retained_terminal_records`, `shared_retained_content_epochs`, `lost_terminal_records_in_txn`, and PostgreSQL SQL for `trash_entry_authority`.
- `pg_engine/inode_allocator.rs`: `AllocatorRuntime`, `capture_quiescent_payload_watermark`, local batch window management (`allocate_with`, `take_from_batch`), client slot persistence, and PostgreSQL SQL for reserving client slots and allocator namespaces.
- `pg_engine/lifecycle.rs`: `drain_startup_catch_up_pages`, `rebootstrap_startup_target`, `PgBackgroundWorkers`, `run_startup_catch_up_session`, and `start_background_poll`.

Lock ordering invariant (enforced across all edits): when acquiring multiple metadata locks, always acquire `local_position_lock` before `pending_state`, and `pending_state` before `active_open_inodes`. For client sessions, always acquire `client_session_refresh` before `client_session_state`, and never hold `client_session_state` across remote I/O.

## Plan of Work

### Milestone 1: Foundation, Conflict Resolution, Local Cursor State, and Bounded Batching

1. In `crates/studiofs-meta/src/shared_metadata/ports.rs`, add `SharedRetainedAuthorityPort` with `list_retained_authority` and `read_retained_authority_receipts` (no default bodies) and re-export it from `shared_metadata.rs`.
2. Create `crates/studiofs-meta/src/shared_metadata/replication.rs` exposing submodules `local_state`, `remote_apply`, `batching`, `sessions`, `allocator`, `retained`, `s3_credentials`, and `coordinator`.
3. Move `LocalEventRange`, `LocalEventProgress`, `PendingReplicationState`, `PendingHiddenWindow`, `PendingVisibleWindow`, `ClaimedPendingBatch`, `PendingMutationHint`, `StartupSnapshotImportMode`, all local counter constants (byte-identical), `local_graph_survives_unclean_shutdown`, `is_local_pg_snapshot_state_counter`, interval algebra (`merge_local_event_ranges`, `subtract_local_event_ranges`, `trim_local_event_ranges_before`, `flushed_event_seq_for_progress`, `flushed_event_seq_after_completed_ranges`), and `lock_with_replay_execution` into `shared_metadata/replication/local_state.rs`.
4. Move the entire `pg_engine/remote_apply.rs` into `shared_metadata/replication/remote_apply.rs` and delete `pg_engine/remote_apply.rs`. Replace the three `tokio_postgres::Row` decoding functions with backend-neutral `decode_replayed_batch(&[ReplayedEventRow], ...)` and `decode_replayed_rows(&[ReplayedEventRow], client_id)` over `crate::shared_metadata::ReplayedEventRow`. Keep a tiny `tokio_postgres::Row -> ReplayedEventRow` conversion helper in `pg_engine/metadata_io.rs` for PostgreSQL callers and tests.
5. Create `shared_metadata/replication/batching.rs` by moving `projected_child_purge_group_len`, `encoded_event_response_bytes`, `split_projected_event_batches` (returning `Vec<EncodedEventBatch>`), `publication_digest` (returning `Option<[u8; 32]>`), `is_retained_publication_rejection`, and `lost_terminal_records_in_txn`.
6. Update `pg_engine` to import these types and functions from `crate::shared_metadata::replication` and verify `cargo check -p studiofs-meta --all-targets`.

### Milestone 2: Client Sessions, Allocator Runtime, Retained Trash Orchestration, S3 Credentials Observer, and PG Port Adapter

1. Create `shared_metadata/replication/sessions.rs` containing `HEARTBEAT_INTERVAL`, `FAILED_REFRESH_BACKOFF`, `LEASE_TTL`, `INACTIVE_SESSION_RETENTION`, `PRUNE_INACTIVE_BATCH_LIMIT`, `SessionRole`, `PolicyValidation`, `HeartbeatError`, `StampError`, `SessionOwner`, `ManagedSessionLease`, `ClientSessionState`, `RefreshMode`, `current_session_capabilities`, `evaluate_protocol_for_role`, and `ClientSessionManager` driving registration, renewal, rotation on `Fenced`, single-flight refresh, policy-epoch revalidation, and release through `&dyn SharedSessionPort` + `&dyn SharedVolumeBootstrapPort`.
2. Create `shared_metadata/replication/allocator.rs` containing `AllocatorRuntime`, `AllocatorBootstrapRetryState`, `AllocatorBootstrapOutcome`, `next_allocator_bootstrap_retry_delay`, `capture_quiescent_payload_watermark`, `pending_payload_watermark`, `clear_published_payload_watermark`, local window management (`take_from_batch`, `take_ids_from_batch`, `take_id_from_batch`, `allocate_with`), client slot persistence (`load_persisted_client_slot`, `persist_client_slot`, `ensure_client_slot` via `&dyn SharedAllocatorPort`), and paired namespace minting via `SharedAllocatorPort::reserve_allocator_namespaces`.
3. Create `shared_metadata/replication/retained.rs` containing `RetainedLifecycleSweep`, `RETAINED_LIFECYCLE_INTERVAL`, `ORPHAN_FINALIZE_BATCH`, `take_fair_orphan_batch`, `run_retained_lifecycle_once`, `finalize_deferred_orphans_batch`, `losing_retained_terminal_records`, and `shared_retained_content_epochs`, driven via `SharedRetainedAuthorityPort`, `SharedVolumeSettingsPort`, `SharedVolumeBootstrapPort`, and `SharedEventLogPort`.
4. Create `shared_metadata/replication/s3_credentials.rs` containing `apply_shared_s3_format_info` and `refresh_shared_s3_format_info` delivering `SharedS3CredentialsObserver` callbacks when shared S3 credentials change on metadata refresh.
5. Create `pg_engine/shared_adapter.rs` implementing `SharedEventLogPort`, `SharedVolumeBootstrapPort`, `SharedSessionPort`, `SharedAllocatorPort`, `SharedVolumeSettingsPort`, and `SharedRetainedAuthorityPort` over `PgConnectionPool` + existing PostgreSQL SQL, preserving exact error classifications and transaction semantics.
6. Delegate `PgMetaEngine`'s session, allocator, retained-trash, and S3-credential methods to `shared_metadata::replication` + `PgSharedMetadataAdapter`.

### Milestone 3: Flush Orchestration and Pull/Replay State Machine

1. Create `shared_metadata/replication/coordinator.rs` moving the backend-independent flush orchestration (`PendingServingReplay`, `PendingServingReplayMode`, `SelectedLocalEvents`, `local_event_range_contains`, `selected_local_event_seq`, `attrs_match_repair_identity`, `attrs_match_repair_candidate`, `attrs_are_repair_candidate_baseline`, `push_repaired_overlay_events`, `restorable_recovery_dentries`, `should_flush_due_interval`, `publish_projected_batches_with_retry` using `events::ensure_publishable` + `StampError` single-flight refresh & retry + `SharedEventLogPort::publish_event_batch` + payload watermark publication) and the backend-independent pull/replay state machine (`MetadataSyncSource`, `SharedSyncProgressState`, `SharedSyncProgressSnapshot`, `replay_cancelled`, `drain_startup_catch_up_pages`, `rebootstrap_startup_target`, `validate_replay_cursor_against_floor`, `frozen_sync_target_version`, `pull_and_decode_replay_page` via `SharedEventLogPort::read_event_page`, `apply_replay_page_atomically_locked`, `pull_and_reconcile_foreign_events`).
2. Wire `pg_engine/replication_flush.rs`, `pg_engine/metadata_sync.rs`, `pg_engine/lifecycle.rs`, and `pg_engine/metadata_io.rs` to call the coordinator functions through `PgSharedMetadataAdapter`, removing duplicated logic from `pg_engine/`.

### Milestone 4: Validation, Grep Audit, and Focused Commits

1. Run `cargo fmt --all -- --check` (or `cargo fmt` on changed files).
2. Run `cargo check -p studiofs-meta --all-targets`.
3. Run `cargo clippy -p studiofs-meta --all-targets -- -D warnings`.
4. Run focused `cargo test -p studiofs-meta` suites covering `shared_metadata`, `remote_apply`, `replication_backlog`, `metadata_paging`, `client_session_leases`, `inode_allocator`, `lifecycle`, `runtime`, `lock_order`, and `local_state`.
5. Run grep check proving zero `tokio_postgres`, `postgres_types`, `pg_engine`, or SQL queries inside `crates/studiofs-meta/src/shared_metadata/replication/`.
6. Run `git diff --check`.
7. Update this ExecPlan's `Progress` and `Outcomes & Retrospective` sections and commit in focused commits with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Concrete Steps

All commands run from repository root `E:\dev\studiofs-cli`:

    cargo check -p studiofs-meta --all-targets
    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo fmt --all -- --check
    cargo test -p studiofs-meta --lib shared_metadata
    cargo test -p studiofs-meta --lib pg_engine::tests::remote_apply
    cargo test -p studiofs-meta --lib pg_engine::tests::replication_backlog
    cargo test -p studiofs-meta --lib pg_engine::tests::metadata_paging
    cargo test -p studiofs-meta --lib pg_engine::tests::client_session_leases
    cargo test -p studiofs-meta --lib pg_engine::tests::inode_allocator
    cargo test -p studiofs-meta --lib pg_engine::tests::lifecycle
    cargo test -p studiofs-meta --lib pg_engine::tests::runtime
    rg -n "tokio_postgres|postgres_types|pg_engine|SELECT |INSERT |UPDATE |DELETE " crates/studiofs-meta/src/shared_metadata/replication/
    git diff --check

## Validation and Acceptance

The final review uses the four static gates above and the focused `shared_metadata` and `pg_engine` filters. Run the 19 named PostgreSQL cases with the command below. The PostgreSQL fixtures load `.env` directly without printing it.

    cargo test -p studiofs-meta --lib -- --ignored --exact --test-threads=1 `
        pg_engine::tests::lifecycle::command_pool_discards_client_after_cancellation_and_reuses_success `
        pg_engine::tests::lifecycle::volume_settings_port_cas_conflict_releases_row_lock_before_returning `
        pg_engine::tests::lifecycle::command_pool_capacity_is_bounded_by_configured_pool_size `
        pg_engine::tests::lifecycle::command_pool_reuses_connection_for_repeated_remote_metadata_queries `
        pg_engine::tests::lifecycle::command_pool_discards_client_after_application_error `
        pg_engine::tests::lifecycle::test_pg_volume_settings_authoritative_cas_converges_two_clients `
        pg_engine::tests::lifecycle::test_pg_compression_policy_cas_checkpoint_and_replication `
        pg_engine::tests::volume_protocol::mount_policy_change_freezes_local_writer `
        pg_engine::tests::volume_protocol::pending_events_stay_unpublished_while_the_policy_cannot_represent_them `
        pg_engine::tests::volume_protocol::compatible_epoch_change_during_publication_keeps_local_writer `
        pg_engine::tests::client_session_leases::client_session_leases_validate_policy_epoch_and_role_capabilities `
        pg_engine::tests::client_session_leases::client_session_leases_register_renew_and_close_pg_engines `
        pg_engine::tests::lifecycle::test_pg_retained_restore_purge_conflict_preserves_local_loser `
        pg_engine::tests::lifecycle::test_pg_retained_stale_expiry_after_period_raise_is_retired `
        pg_engine::tests::metadata_paging::pg_foreign_event_page_rejects_a_pruned_replay_gap `
        pg_engine::tests::replication_backlog::oversized_event_gap_survives_local_delete_and_retries_after_restart `
        pg_engine::tests::lifecycle::startup_catch_up_rebases_stale_client_from_replay_gap_preserving_pending_overlay `
        pg_engine::tests::lifecycle::startup_catch_up_retry_keeps_frozen_target_while_remote_head_advances `
        pg_engine::tests::lifecycle::volume_settings_port_deadline_bounds_pool_checkout

- `rg -n "tokio_postgres|postgres_types|pg_engine|SELECT |INSERT |UPDATE |DELETE " crates/studiofs-meta/src/shared_metadata/replication/` exits with code 1 (zero matches).
- `cargo check -p studiofs-meta --all-targets` and `cargo clippy -p studiofs-meta --all-targets -- -D warnings` exit 0 with zero warnings.
- `cargo fmt --all -- --check` and `git diff --check` exit 0.
- All non-ignored unit tests in `studiofs-meta` covering replication, remote apply, flush, replay, client sessions, allocator, retained trash, and shared metadata pass with nonzero test counts.
- Any PostgreSQL-backed ignored tests are reported explicitly as environment-gated if a live PostgreSQL service is not running.

### Review follow-up PostgreSQL cases

The 19 cases above and the additional 20 cases below use the same exact-name
command. Prefix each additional case with `pg_engine::tests::`.

- `baseline_chaos::pg_startup_degraded_mode_serves_local_writes_and_recovers_on_reopen`
- `inode_allocator::sfs623_pg_allocator_two_fresh_roots_receive_four_unique_namespaces`
- `inode_allocator::sfs623_pg_allocator_untrustworthy_state_mints_fresh_pair_online`
- `inode_allocator::sfs623_pg_allocator_invalid_namespace_does_not_commit`
- `inode_allocator::sfs623_pg_allocator_watermarks_persist_monotonically_across_reopen`
- `lifecycle::volume_settings_ports_reject_stale_session_token_without_writing`
- `lifecycle::startup_catch_up_fault_before_page_fetch_reopens_from_original_cursor`
- `lifecycle::startup_catch_up_fault_after_later_page_fetch_reopens_from_last_committed_page`
- `lifecycle::startup_catch_up_fault_before_local_commit_reopens_without_partial_page`
- `lifecycle::startup_catch_up_fault_after_local_commit_reopens_from_committed_page`
- `lifecycle::startup_catch_up_single_oversized_batch_is_applied_atomically`
- `lifecycle::startup_catch_up_reports_rebootstrap_below_retained_event_log_floor`
- `lifecycle::startup_catch_up_reaches_live_at_frozen_target_while_remote_head_advances`
- `lifecycle::retained_restore_split_batches_self_ack_and_restart_convergence`
- `remote_apply::test_pg_own_flush_does_not_skip_earlier_foreign_batch`
- `remote_apply::test_pg_reopen_after_same_dir_concurrent_writes_recovers_without_discover`
- `remote_apply::test_pg_reopen_after_publish_before_local_persist_recovers_without_discover`
- `remote_apply::test_pg_reopen_after_claimed_multi_event_batch_preserves_sequence_without_discover`
- `replication_backlog::hidden_flush_tail_is_republished_in_next_batch_and_acknowledged_after_remount`
- `volume_protocol::volume_protocol_waiting_update_rechecks_policy_epoch_on_live_postgres`

All 39 exact-name cases passed in one serial run. The final build additionally
passed `volume_settings_port_cas_conflict_releases_row_lock_before_returning`,
`volume_settings_port_deadline_bounds_pool_checkout`, and
`volume_settings_ports_reject_stale_session_token_without_writing` under
`pg_engine::tests::lifecycle`. The final replay query matched the base branch
byte-for-byte. The port traits and persisted cursor keys remained byte-identical.

### PR #1119 CI and Kilo follow-up

The workflow's rustdoc command is `cargo doc --workspace --no-deps` with
`RUSTDOCFLAGS=-Dwarnings`. The equivalent crate-scoped Windows check passed with
`RUSTFLAGS=-Dwarnings`, `RUSTDOCFLAGS=-Dwarnings`, and
`cargo +1.95.0 doc -p studiofs-meta --no-deps`.

On the final implementation, formatting, `git diff --check`, crate check,
Clippy with default and all features, and the coordinator dependency scan passed.
The `shared_metadata` filter passed 28 tests. The `pg_engine` filter passed 497
tests with 248 ignored. The `test-successor` filter passed six tests and the
release-profile guard rejected that feature as expected. The four Python quality
scripts passed 37 tests in total. Three required a native retry because the
Windows sandbox denied access to Python temporary directories.

The service selection combines the 39 cases above, the remaining two
`baseline_chaos` cases, the new checkpoint and session-expiry regressions, the two
snapshot reconstruction cases, and named cases with diagnostic text assertions.
The CLI and integration assertions selected by the same CI job refer to CLI
accounting, checkpoint availability, and CLI shutdown diagnostics outside the
adapter's converted storage errors. The PostgreSQL fixture loads `.env` without
printing it.

    $names = Get-Content target/sfs1035-review-live-names.txt
    cargo test -p studiofs-meta --lib -- --ignored --exact --test-threads=1 @names

The name list and per-test results are in `target/sfs1035-review-live-names.txt`
and `target/sfs1035-review-live.log`. All 65 cases passed on the first fixed
build. The final build reran the serialization abort, lease expiry, checkpoint
selection including its baseline fallback, and both snapshot reconstruction
cases. All five passed in `target/sfs1035-review-final-live.log`.

To rebuild the name list, combine the previous 39 exact names with these 26
additional cases, prefixing each with `pg_engine::tests::`.

- `baseline_chaos::pg_aborted_publish_transaction_preserves_cursor_and_retries_cleanly`
- `baseline_chaos::pg_connection_loss_recovers_pooled_publish_and_sync`
- `client_session_leases::client_session_leases_failed_heartbeat_preserves_local_reads_and_recovers`
- `client_session_leases::client_session_leases_fence_expired_generations_on_live_postgres`
- `client_session_leases::client_session_leases_register_and_close_janitor`
- `client_session_leases::pg_session_port_returns_persisted_lease_expiry`
- `janitor::janitor_refuses_missing_interrupted_drifted_or_unsupported_gc_schema`
- `lock_leases::test_pg_foreground_file_lock_does_not_repair_missing_schema`
- `lock_leases::test_pg_open_rejects_missing_file_lock_lease_table`
- `metadata_paging::pg_foreign_event_batch_rejects_mixed_client_identities`
- `metadata_paging::pg_foreign_event_decode_error_identifies_the_event_log_row`
- `metadata_paging::pg_head_state_uses_newest_compatible_checkpoint`
- `migrations::migration_registry_applies_resumes_and_refuses_drift_on_live_postgres`
- `snapshot_control::missing_snapshot_does_not_discard_healthy_pool_connection`
- `snapshot_control::mount_renewal_is_fenced_by_active_cleanup_claim`
- `snapshot_policy::concurrent_release_and_expired_claim_preserve_fencing`
- `snapshot_policy::policy_slot_claim_and_job_insert_are_one_transaction`
- `snapshot_policy::snapshot_job_claim_renew_release_is_fenced`
- `snapshot_policy::snapshot_publish_ready_stores_all_payload_proofs`
- `snapshot_reachability::uploaded_fragment_ledger_batches_preserve_recovery_rows`
- `snapshot_replay::captured_checkpoint_bytes_survive_serving_checkpoint_replacement`
- `snapshot_replay::reconstructs_exact_cut_and_excludes_later_events`
- `startup_schema::startup_schema_command_timeout_falls_back_to_local_first`
- `startup_schema::startup_schema_distinguishes_additive_optional_absent_and_incompatible_schemas`
- `startup_schema::startup_schema_refuses_damaged_event_publication_fence_until_repair`
- `volume_protocol::contract_ddl_step_refused_while_any_volume_needs_feature_and_allowed_once_retired_or_available`

## Idempotence and Recovery

Every milestone is an additive extraction followed by mechanical rewiring and deletion of the old copy in `pg_engine/`. Because we never modify persisted redb counter keys, wire formats, or SQL schema, every step is safely repeatable and reversible via `git diff` / `git checkout` of individual files if needed (never using destructive resets).

## Artifacts and Notes

(Recorded during implementation and validation.)

## Interfaces and Dependencies

In `crates/studiofs-meta/src/shared_metadata/ports.rs`, add:

    pub trait SharedRetainedAuthorityPort: Send + Sync {
        fn list_retained_authority<'a>(
            &'a self,
            volume_id: i64,
            ctx: &'a RemoteCallContext,
        ) -> SharedMetadataFuture<'a, Vec<crate::trash::RetainedEntry>>;

        fn read_retained_authority_receipts<'a>(
            &'a self,
            volume_id: i64,
            receipts: &'a [Ino],
            ctx: &'a RemoteCallContext,
        ) -> SharedMetadataFuture<'a, Vec<crate::trash::RetainedEntry>>;
    }

In `crates/studiofs-meta/src/shared_metadata/replication.rs`, expose:

    pub mod allocator;
    pub mod batching;
    pub mod coordinator;
    pub mod local_state;
    pub mod remote_apply;
    pub mod retained;
    pub mod s3_credentials;
    pub mod sessions;

No new external crate dependencies are added.
