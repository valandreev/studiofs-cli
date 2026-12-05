# Extract Backend-Neutral Checkpoints, Bootstrap, Pruning and Volume Version Policy (SFS-1036)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds.

This document is maintained in accordance with `.agent/PLANS.md` from the repository root. It builds on the checked-in predecessor plan `.agent/execplans/sfs-1035-replication-coordinator.md`, which moved the replication coordinator, event projection and bounded replay into `crates/studiofs-meta/src/shared_metadata/replication/`.

## Purpose / Big Picture

StudioFS mounts a volume from a local `redb` database and synchronizes it through a shared metadata backend, which today is PostgreSQL. Each client periodically publishes a serving checkpoint: a full snapshot of the serving metadata at one event-log version. Peers bootstrap from that checkpoint and replay newer events. Old event-log batches that a published checkpoint already covers are pruned so the history stays bounded. The per-volume protocol policy (epoch, required capabilities, feature states) decides who may read, write and run maintenance.

Before this change, the decisions behind that machinery were written inline with PostgreSQL rows and SQL. These decisions are when a checkpoint is stale, when a source cut is eligible, how a checkpoint lease, publication and release are sequenced, and how a compatible checkpoint is chosen and retried. They also cover how far pruning may advance and when a policy cutover may commit. A second backend (the next one is Redis-compatible, planned for 0.2.7) would have had to clone that coordination code.

After this change, those decisions live in a backend-neutral module, `crates/studiofs-meta/src/shared_metadata/checkpoints.rs` and its submodules. Its state machines drive the existing `SharedCheckpointPort` and `SharedVolumeBootstrapPort` traits. PostgreSQL implements `SharedCheckpointPort` in `crates/studiofs-meta/src/pg_engine/shared_adapter.rs` using the existing SQL, advisory locks and schema. The PostgreSQL engine publishes checkpoints and prunes history through that adapter. Persisted formats, SQL statements and schema are unchanged.

A contributor can see it working three ways. First, the backend-neutral unit tests in `crates/studiofs-meta/src/shared_metadata/tests.rs` drive the shared state machines against an in-memory adapter. They show lease contention, fenced retry, superseded publication, prune-versus-replay races that surface `RebootstrapRequired`, and maintenance fencing, with no PostgreSQL. Second, the existing live PostgreSQL checkpoint, pruning, rebootstrap, stale-cursor and Snapshot v2 retention tests pass unchanged through the new adapter. Third, `rg` finds no `tokio_postgres` or SQL inside `crates/studiofs-meta/src/shared_metadata/checkpoints/`.

## Progress

- [x] (2026-12-05) Branched `feature/sfs-1036-extract-backend-neutral-checkpoints` from `origin/main` at `45ea75ab` (SFS-1035 merged). Read the root and `studiofs-meta` contracts, ADR 0019, the shared metadata protocol document, and the SFS-1035 plan.
- [x] (2026-12-05) Audited `pg_engine/checkpoint_coordinator.rs`, `checkpoint_freshness.rs`, `event_log_pruning.rs`, `metadata_io.rs` (checkpoint selection and import), `volume_protocol.rs` (cutover and maintenance fencing), `shared_adapter.rs`, the `SharedCheckpointPort` trait and its in-memory test adapter.
- [x] (2026-12-05) Milestone 1: backend-neutral freshness policy and checkpoint generation state machine; PostgreSQL implements claim, release and publish on `SharedCheckpointPort`.
- [x] (2026-12-05) Milestone 2: backend-neutral compatible checkpoint selection and excluded-candidate retry.
- [x] (2026-12-05) Milestone 3: backend-neutral prune decisions and a maintenance-fenced prune driver; PostgreSQL implements `prune_event_log`.
- [x] (2026-12-05) Milestone 4: backend-neutral volume version policy decisions (maintenance evaluation, cutover readiness gate, epoch advance, update CAS).
- [x] (2026-12-05) Milestone 5: documentation of the atomicity and fencing contract, validation, PR.
- [x] (2026-12-05) Review round 2 (PR #1120): moved the startup bootstrap decisions into `checkpoints::bootstrap`; replaced the misnamed race test and added a bounded stale-epoch retry test and a live PostgreSQL replay-reader lock test; gave each prune remote call its own deadline; restored the quiet idle prune for a volume without a policy row; limited the missed-turn mapping to the checkpoint lease; removed duplicate helpers; added the ADR 0019 section. The CLI cutover rewiring is descoped (see Decision Log).

## Surprises & Discoveries

- Observation: `SharedCheckpointPort` already existed (SFS-1034) with `claim_checkpoint_lease`, `release_checkpoint_lease`, `publish_checkpoint` and `prune_event_log`, but only the in-memory test adapter implemented it. The PostgreSQL engine published and pruned with inline SQL.
  Evidence: `rg "impl SharedCheckpointPort"` matched only `shared_metadata/tests.rs`.
- Observation: cutover (`inspect_cutover_dry_run`, `execute_feature_cutover`) and compatible checkpoint reads were already behind `SharedVolumeBootstrapPort` in the PostgreSQL adapter, and the readiness evaluator is the domain function `crate::volume_protocol::evaluate_cutover_readiness`. What remained in PostgreSQL code were the decisions around it: the refusal message, whether maintenance requirements changed, the epoch advance, the update CAS, and the maintenance capability evaluation.
- Observation: the replay-versus-prune cursor check (`validate_replay_cursor_against_floor`) and batch continuity check (`validate_decoded_batch_continuity`) were already backend-neutral after SFS-1035. PostgreSQL atomically pairs them with the page read by taking `pg_advisory_xact_lock_shared` before reading the floor; the pruner takes the exclusive `pg_try_advisory_xact_lock` on the same key.

## Decision Log

- Decision: Implement the existing `SharedCheckpointPort` for PostgreSQL rather than adding a new port. Keep the PostgreSQL engine methods (`try_claim_checkpoint_lease`, `release_checkpoint_lease`, `build_and_publish_checkpoint`, `run_event_log_prune_once`) as thin wrappers so existing tests keep their call sites.
  Rationale: SFS-1034 already defined the abstract atomic checkpoint publish, fenced lease and maintenance-fenced prune operations; extending them follows the SFS-1035 pattern and avoids a parallel mechanism.
  Date/Author: 2026-12-05 / Claude
- Decision: PostgreSQL reports a superseded checkpoint version and an expired or superseded checkpoint lease the same way, as `LeaseLost { lease_kind: "checkpoint" }`, because one fenced `UPSERT_FENCED_METADATA_CHECKPOINT` statement covers both and returns no row. The shared state machine treats `CasConflict` and `LeaseLost` alike as `None`, a coordination miss, never success.
  Rationale: distinguishing the two would need an extra statement inside the publication transaction. Both outcomes require the same caller action: refresh freshness and retry later.
  Date/Author: 2026-12-05 / Claude
- Decision: Extend `CheckpointPublishResponse` with the freshness counters observed in the same atomic step (`total_event_payload_bytes`, `checkpoint_total_event_bytes`, `checkpoint_age_ms`, `format_info_present`), mirroring `PublishEventBatchResponse`.
  Rationale: the PostgreSQL engine records freshness from the upsert's returned row; dropping it would add a remote read after every publication.
  Date/Author: 2026-12-05 / Claude
- Decision: `SharedCheckpointPort::prune_event_log` returns `Option<EventLogPruneResponse>`; `None` means nothing is eligible or a concurrent pruner holds the exclusion.
  Rationale: the PostgreSQL pruner already returns `None` for both cases. A fabricated response would report a floor it did not observe.
  Date/Author: 2026-12-05 / Claude
- Decision: The shared prune driver reads the volume policy through `SharedVolumeBootstrapPort::read_volume_protocol`, builds a `MaintenanceFence` from that epoch and this binary's declared maintenance capabilities, and retries once on `MaintenanceFenced(PolicyEpochStale)`. The PostgreSQL adapter keeps `fence_maintenance` (row lock, trigger session settings, capability evaluation) and additionally rejects a fence whose epoch differs from the locked epoch.
  Rationale: the maintenance fence must come from the caller to be backend-neutral, and the epoch comparison is what makes it a fence. The epoch is cached in an engine-wide `Arc<AtomicU64>` and the policy is read only when it is unknown or after one stale-epoch refusal, so a steady prune tick adds no query. Pruning does not use a publication session.
  Date/Author: 2026-12-05 / Claude
- Decision: Keep the CLI `studiofs upgrade` cutover calls on the public PostgreSQL functions. Only the backend-neutral decisions move into `checkpoints::volume_policy`.
  Rationale: the CLI connects with a one-shot client and accepts an optional expected epoch, while the port requires one. Rewiring the CLI is not needed to make the policy decisions reusable.
  Date/Author: 2026-12-05 / Claude
- Decision: Review round 2 keeps the CLI descope. Routing `studiofs upgrade` through `SharedVolumeBootstrapPort` needs a public constructor for `PgSharedMetadataAdapter` from a CLI DSN (pool, TLS, bound volume), which is new public API, not a small change. A follow-up issue owns it.
  Date/Author: 2026-12-05 / Claude
- Decision: The startup checkpoint decisions (`should_download_startup_checkpoint` and the post-download recheck with the replay start version) live in `checkpoints::bootstrap` as pure functions. PostgreSQL calls them; the redb import stays engine-local. Behavior is unchanged.
  Date/Author: 2026-12-05 / Claude
- Decision: When the volume has no policy row, the prune driver still sends the request with the unknown-epoch sentinel and does not cache it. The backend answers its cheap "nothing to prune" check first, as `main` did, so an idle tick returns `None` quietly; when something is eligible, the backend fence refuses with `ProtocolRejected(Missing)` and nothing is deleted.
  Rationale: restores `main`'s quiet background tick while keeping deletion fail-closed.
  Date/Author: 2026-12-05 / Claude
- Decision: `prune_event_log_fenced` takes a context factory, so each of up to four remote calls (policy read, prune, re-read, retry) gets its own full deadline, as the single prune transaction did on `main`.
  Date/Author: 2026-12-05 / Claude
- Decision: `publish_checkpoint_fenced` maps only `LeaseLost { lease_kind: "checkpoint" }` to a missed turn; a lost client session lease propagates.
  Date/Author: 2026-12-05 / Claude
- Decision: `CheckpointPublishRequest::checkpoint_bytes` becomes `Arc<Vec<u8>>`, `EventLogPruneResponse` gains `total_pruned_rows`, and the checkpoint upsert `RETURNING` list gains a trailing `checkpoint_generation` column.
  Rationale: the PostgreSQL port closure needs an owned request, and a shared payload makes that clone cheap and the session retry allocation-free. The pruned-rows total and generation were already reported by the engine; the persisted format and schema are unchanged.
  Date/Author: 2026-12-05 / Claude
- Decision: `publish_checkpoint_fenced` takes a request builder `FnOnce(PublicationFence)`, and the `test-successor` encoding is computed and published inside the PostgreSQL adapter's publish transaction.
  Rationale: the fence comes from the session the state machine acquires, and the successor encoding is a PostgreSQL test-only side table, not a shared decision.
  Date/Author: 2026-12-05 / Claude

## Outcomes & Retrospective

All five milestones are complete. The checkpoint state machine (freshness, generation, selection, pruning, volume policy) lives in `shared_metadata/checkpoints/` with no SQL, and the PostgreSQL engine reaches storage through `SharedCheckpointPort` and `SharedVolumeBootstrapPort`. Persisted PostgreSQL formats and schema are byte-identical; only a `RETURNING` column was added to the upsert.

Seven new backend-neutral tests against the in-memory adapter cover single-flight generation and superseded publication, the one-refresh session fence, lease loss, a replay cursor below the prune floor (typed `RebootstrapRequired`, no short page), retained Snapshot v2 sources with partial prune steps, stale maintenance epoch refresh and capability refusal, and fail-closed backends without maintenance fencing. The PostgreSQL ignored suites for pruning, volume protocol, paging, snapshot replay, and the checkpoint and rebootstrap lifecycle tests pass against the `.env` services (50 tests, plus 3 under `test-successor`).

Review round 2 renamed that test to `replay_cursor_below_prune_floor_surfaces_rebootstrap_not_a_short_page`, since it proves the floor check rather than a race, and added the real concurrency proofs: `persistent_stale_maintenance_epoch_retries_once_then_fails_typed` (exactly two prune calls, one policy re-read, typed error), `missing_volume_protocol_is_quiet_when_idle_and_refuses_deletion`, `non_checkpoint_lease_loss_propagates_from_publication`, bootstrap decision unit tests, and the live `pg_event_log_prune_defers_while_a_replay_reader_holds_the_shared_lock`, which holds the reader's `pg_advisory_xact_lock_shared` in a separate transaction, asserts the prune defers with nothing deleted, then releases and asserts it proceeds.

Left out: the CLI `studiofs upgrade` path still calls the PostgreSQL cutover functions directly (see Decision Log; follow-up issue). Mounted E2E scenarios were not run; this change does not alter mounted IO.

## Context and Orientation

The crate is `crates/studiofs-meta`. Terms used below:

A serving checkpoint is the exported serving metadata at one event-log version (the "cut"). The baseline checkpoint slot is `metadata_state.snapshot` (byte format 4, schema 1); it is the prune anchor. Optional newer encodings live in `serving_checkpoint_encodings`. A checkpoint lease (`bootstrap_checkpoint_leases`) makes publication single-flight per volume and carries a fencing token. A publication fence (`PublicationFence`) is the session lease plus validated policy epoch that the backend checks atomically with every publication. A maintenance fence (`MaintenanceFence`) is the policy epoch plus maintenance capabilities checked atomically with destructive maintenance, which is pruning in this plan. The prune floor (`metadata_state.event_log_prune_floor`) is the highest batch version that may already be deleted; a replay cursor below it must rebootstrap from a checkpoint.

Files before the change:

- `src/pg_engine/checkpoint_freshness.rs`: freshness policy (version lag, payload bytes, age) and diagnostics state, plus engine glue.
- `src/pg_engine/checkpoint_coordinator.rs`: worker thread, request coalescing, retry backoff, source-cut eligibility, lease claim and release SQL, fenced publication with one session-refresh retry.
- `src/pg_engine/event_log_pruning.rs`: safe-floor arithmetic and the prune transaction.
- `src/pg_engine/metadata_io.rs`: compatible checkpoint selection with up to eight excluded-candidate retries and baseline fallback, plus checkpoint import into `redb`.
- `src/pg_engine/volume_protocol.rs`: maintenance fencing, policy update CAS, cutover execution.
- `src/shared_metadata/{ports,types,error}.rs`: port traits and types; `src/shared_metadata/tests.rs`: in-memory adapter and tests.

Lock order is unchanged: `local_position_lock`, then `pending_state`, then `active_open_inodes`. Checkpoint capture holds `replication_lock` and then `pending_state`.

## Plan of Work

Milestone 1 creates `src/shared_metadata/checkpoints.rs` with submodules `freshness`, `generation`, `selection`, `pruning` and `volume_policy`. `freshness.rs` receives the policy, input, decision and state types, the defaults, and `CheckpointFreshnessObservation` (moved from `metadata_io.rs`), together with their unit tests. `generation.rs` receives request coalescing (`CheckpointCoordinatorState`), retry backoff, the source-cut predicates, and two new functions. `run_under_checkpoint_lease` sequences claim, build-and-publish and release, and never releases after shutdown. `publish_checkpoint_fenced` publishes through `SharedCheckpointPort`, refreshing the session and retrying once on `SessionFenceLost` or `PolicyEpochStale`, and maps `CasConflict`/`LeaseLost` to `None`. The PostgreSQL adapter implements `claim_checkpoint_lease`, `release_checkpoint_lease` and `publish_checkpoint` with the existing SQL. `checkpoint_coordinator.rs` keeps the worker thread, local cut capture and checkpoint encoding, and calls the shared functions.

Milestone 2 moves `ExcludedCheckpoint`, `CheckpointSelection`, the retry budget, `check_bootstrap_descriptor_compatibility` and the selection loop into `selection.rs`. The loop takes a selector closure, so PostgreSQL keeps running every candidate query inside the caller's repeatable-read snapshot.

Milestone 3 moves `calculate_safe_prune_floor`, `should_skip_event_log_prune` and the durable-floor rule into `pruning.rs`, adds `prune_event_log_fenced`, and moves the PostgreSQL prune transaction into the adapter's `prune_event_log`.

Milestone 4 moves `evaluate_maintenance`, the read-operation check, the maintenance-change test, the cutover refusal message, the epoch advance and the update CAS decision into `volume_policy.rs`. PostgreSQL keeps row locks, the Janitor advisory try-lock and lease probes that implement `MaintenanceInProgress`, and the audit inserts.

Milestone 5 documents the atomicity and fencing contract in `docs/architecture/shared-metadata-protocol.md` and ADR 0019, runs validation, and opens the PR.

## Concrete Steps

Run from the repository root:

    cargo fmt --all
    cargo check -p studiofs-meta --all-targets
    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo test -p studiofs-meta --lib shared_metadata
    cargo test -p studiofs-meta --lib pg_engine
    rg -n "tokio_postgres|postgres_types|pg_engine|SELECT |INSERT |UPDATE |DELETE " crates/studiofs-meta/src/shared_metadata/checkpoints crates/studiofs-meta/src/shared_metadata/checkpoints.rs
    git diff --check

Live PostgreSQL cases run with `.env` loaded by the test fixtures, exact names, one thread:

    cargo test -p studiofs-meta --lib -- --ignored --exact --test-threads=1 <names>

## Validation and Acceptance

Acceptance requires all static gates to pass and the focused `shared_metadata` and `pg_engine` unit filters to pass with nonzero counts. The new in-memory tests must show that a prune between the head read and the page read yields `RebootstrapRequired` and never a short success, that lease contention and superseded publication are not reported as success, that a stale fence retries exactly once, and that pruning refuses a stale maintenance epoch. The named live PostgreSQL checkpoint, pruning, rebootstrap and retention cases must pass. The scan above must return no matches.

## Idempotence and Recovery

Every step is a source edit validated by compilation and tests; rerunning commands is safe. No schema, SQL text or persisted format changes, so no migration or rollback is needed.

## Artifacts and Notes

Test transcripts are summarized in `Outcomes & Retrospective` with exact pass counts.

## Interfaces and Dependencies

No new dependencies. In `crate::shared_metadata::checkpoints` (crate-visible):

    generation::run_under_checkpoint_lease(claim, build_and_publish, release, shutting_down) -> MetaResult<CheckpointGeneration<T>>
    generation::publish_checkpoint_fenced(port, request_template, acquire_session, force_refresh_session, run_async) -> MetaResult<Option<CheckpointPublishResponse>>
    selection::select_and_decode_checkpoint(has_alternatives, select) -> MetaResult<(BootstrapCheckpointDescriptor, ServingCheckpoint)>
    pruning::prune_event_log_fenced(checkpoint_port, bootstrap_port, volume_id, max_batches, ctx) -> SharedMetadataResult<Option<EventLogPruneResponse>>
    volume_policy::{evaluate_maintenance, check_read_operations, maintenance_requirements_changed, require_cutover_ready, advance_policy_epoch, resolve_policy_update}

Port changes: `SharedCheckpointPort::prune_event_log` returns `Option<EventLogPruneResponse>`, and `CheckpointPublishResponse` gains four observed freshness fields.
