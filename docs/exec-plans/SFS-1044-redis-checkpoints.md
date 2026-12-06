# Redis durable checkpoints, bootstrap reads, and replay-safe pruning (SFS-1044)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It is maintained in accordance with `.agent/PLANS.md`.

## Purpose / Big Picture

StudioFS keeps shared metadata as an ordered event log plus periodic *serving checkpoints* (a serialized snapshot of the metadata state at one event-log version). A client that was offline for a long time, or a brand-new client, must recover from the newest checkpoint and replay only the events after it, instead of replaying unlimited history. The PostgreSQL backend already supports this. After this change, the Redis-compatible backend (Redis OSS 8.0.3+ or Valkey 8.1.3+, crate `studiofs-meta`, feature `redis`) can also:

- publish a serving checkpoint of any size up to 64 GiB under a single-flight lease and the publication fence;
- let a reader select and download the newest compatible checkpoint together with the head version and the event-log prune floor, all observed atomically;
- prune event-log history only below the published baseline checkpoint and below any retained Snapshot v2 source, so replay never silently skips events.

A reader sees this working by running the live Redis tests listed under Validation: a 2.5 MiB checkpoint round-trips byte-for-byte, a crashed upload is never visible, a stale cursor gets `RebootstrapRequired`, and concurrent prune/replay never returns a hole.

## Progress

- [x] (2026-12-06 17:40Z) Read issue SFS-1044, its comment, ADR 0020, the Redis protocol doc, and the PostgreSQL checkpoint semantics.
- [x] (2026-12-06 18:20Z) Lua: eight new functions in `crates/studiofs-meta/src/redis_engine/lua/studiofs_meta_v1.lua` and the reworked `sfs_prune_event_log`.
- [x] (2026-12-06 18:40Z) Rust: `crates/studiofs-meta/src/redis_engine/checkpoint.rs` (builders, decoders, operations, `SharedCheckpointPort` impl); key lists in `keyspace.rs`; refusal codes and prune API in `lua_library.rs`; prune wiring in `bootstrap.rs` and `shared_adapter.rs`.
- [x] (2026-12-06 18:45Z) Existing live tests that load the library and prune pass on Docker Redis 8.0.3.
- [x] (2026-12-06 18:55Z) Protocol doc §3.2 F, §4.4, §4.5, §4.6, §6.1, §6.2 updated to the implemented design.
- [x] (2026-12-06 19:20Z) 18 unit tests in `checkpoint.rs` for builders, decoders, publish (happy path, digest mismatch, ambiguous commit resolved or not), read (download, missing-chunk re-pin), and prune mapping.
- [x] (2026-12-06 19:20Z) 8 live Redis scenarios in `tests/redis_event_log_live.rs`: round trip, lease renew/takeover/fencing, supersede and reap, pinned reader, crash during upload, prune bounds and rebootstrap, concurrent prune/replay, encoding selection and `NeedCompatibleCheckpoint`.
- [x] (2026-12-06 19:30Z) Final validation: fmt, clippy `-D warnings`, `redis_engine` unit tests, full live file, `git diff --check`.

## Surprises & Discoveries

- Observation: SFS-1043 `sfs_prune_event_log` required the Janitor `gc:lock`, but `SharedCheckpointPort::prune_event_log` carries only a `MaintenanceFence`, and PostgreSQL uses only its advisory prune lock.
  Evidence: `EventLogPruneRequest { volume_id, max_batches, fence }` in `crates/studiofs-meta/src/shared_metadata/types.rs`.
- Observation: SFS-1043 prune used `meta.checkpoint_version` even when the baseline was still `pending`; it now counts only a `published` baseline.
- Observation: `cjson` keeps 14 significant digits, so checkpoint documents store numbers as decimal strings.

## Decision Log

- Decision: Prune no longer requires `gc:lock`; the single Lua script provides the exclusion PostgreSQL gets from its advisory lock.
  Rationale: Mirrors the port contract and the PostgreSQL adapter; atomic scripts cannot interleave.
  Date/Author: 2026-12-06 / agent.
- Decision: One published generation per encoding in `chk:index`, keyed `<fmt>:<schema>`; a strictly newer version replaces it and the old generation moves to `chk:reap` atomically.
  Rationale: Matches the PostgreSQL in-place baseline upsert; selection needs only the newest per encoding.
  Date/Author: 2026-12-06 / agent.
- Decision: Orphaned staging generations are retired by the next `sfs_begin_checkpoint` rather than by a time-based staging reaper.
  Rationale: Only the single lease holder stages, so any earlier staging entry is an orphan; this needs no extra scheduler and still bounds leaks to one generation between publications.
  Date/Author: 2026-12-06 / agent.
- Decision: `chk:parts[gen]` counts distinct received chunks (incremented only when the chunk key did not exist) instead of one field per chunk.
  Rationale: O(1) completeness check at commit, idempotent retries, and no O(chunks) cleanup inside the commit script.
  Date/Author: 2026-12-06 / agent.
- Decision: An equal or older version is refused as `LeaseLost { lease_kind: "checkpoint" }`.
  Rationale: PostgreSQL reports the same for a superseded upsert; the shared checkpoint state machine treats it as a coordination miss.
  Date/Author: 2026-12-06 / agent.
- Decision: `read_compatible_checkpoint` is an inherent `RedisEventLogAdapter` method; the full `SharedVolumeBootstrapPort` implementation (identity, cutover) and wiring into mount/bootstrap belong to SFS-1048.
  Rationale: Keeps this change to the checkpoint storage and pruning layer; `BootstrapCheckpointDescriptor::validate_and_decode` still requires PostgreSQL-specific `FormatInfo` fields that SFS-1048 generalizes.
  Date/Author: 2026-12-06 / agent.

- Decision: Address the PR #1129 review. Every commit failure is reconciled through `chk:index`, and a confirmed switch is acknowledged only after a newer `WAITAOF`-confirmed write (`ensure_aof_barrier`). A bounded reap pass runs right after staging. The reap queue is sampled with `HRANDFIELD` (at most 64 entries). Chunks are immutable. Checkpoint event bytes are bounded by the volume total. A malformed `checkpoint_gen_seq`, or a generation still referenced, fails closed. The pin reply is validated before the pin is written. Lease TTLs are capped at 24 h before any write.
  Rationale: Redis memory is not durability. Lua does not roll back after a runtime error. RAM-bounded deployments need reclamation before new uploads. A malformed descriptor or an oversized TTL must not leave a pin or lease that nobody can release.
  Date/Author: 2026-12-06 / agent.

- Decision: Second review round. An interrupted commit is never acknowledged. Commit writes in a fixed order (`chk:active`, `chk:index`, `meta` anchor, retirement, staging records), so every prefix is safe. The read-only `sfs_checkpoint_commit_status` classifies the outcome atomically as `committed`, `absent`, or `partial`, and `partial` maps to `RepairRequired`. Reaping refuses any generation in `chk:active` or referenced by `chk:index`. `sfs_begin_checkpoint` repairs leftover prefixes.
  Rationale: The earlier reconciliation trusted `chk:index` alone. A commit stopped after the index write could then be confirmed as success, and the durability barrier would have made that half-written state permanent.
  Date/Author: 2026-12-06 / agent.

## Outcomes & Retrospective

The Redis backend now publishes chunked, lease- and publication-fenced serving checkpoints, serves atomic compatible-checkpoint reads with reader pins, reclaims retired and orphaned generations in bounded steps, and prunes only below the published baseline and retained Snapshot v2 floors. Evidence (2026-12-06, Docker `redis:8.0.3`):

    cargo test -p studiofs-meta --features redis --lib redis_engine
    test result: ok. 208 passed; 0 failed
    cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored
    test result: ok. 23 passed; 0 failed

Remaining, owned by SFS-1048: implementing the full `SharedVolumeBootstrapPort` for Redis, generalizing `BootstrapCheckpointDescriptor::validate_and_decode` beyond PostgreSQL `FormatInfo`, and wiring checkpoint publication, bootstrap, and periodic pruning into the mounted runtime. The concurrent prune/replay scenario relies on natural scheduling for interleaving; it proves contiguity for whatever interleaving occurs rather than forcing a specific one.

## Context and Orientation

All code is in `crates/studiofs-meta` and compiled only with `--features redis`.

`src/redis_engine/lua/studiofs_meta_v1.lua` is a Redis Function library (Lua 5.1) loaded once with `FUNCTION LOAD`. Each function validates everything first (Phase 1) and only then writes (Phase 2), because Redis Lua does not roll back partial writes. Refusals are returned as arrays `{"err", CODE, ...}`. `src/redis_engine/lua_library.rs` embeds the source, builds `FCALL` commands, decodes replies, and maps refusal codes to `SharedMetadataError` in `mapped_refusal`. The library checksum is recorded in the deployment layout registry, so any Lua change requires an explicit `studiofs init`/`upgrade` on an existing deployment; the Redis backend has not shipped, so no compatibility shim is needed.

`src/redis_engine/keyspace.rs` names every key. Volume keys share the `{v:<id>}` hash tag. Checkpoint keys are `chk:lease`, `chk:index`, `chk:active`, `chk:staging`, `chk:parts`, `chk:readers`, `chk:reap`, and dynamic chunk keys `chk:blob:<gen>:<idx>` (built by `VolumeKeys::checkpoint_blob_key`). Their encodings are documented in `docs/architecture/redis-metadata-keyspace-protocol.md` §3.2 F and §4.5.

`src/redis_engine/checkpoint.rs` holds the Rust side: `publish_checkpoint` (begin, up to eight concurrent chunk uploads, commit, unknown-outcome resolution, bounded reaping), `read_compatible_checkpoint` (pin, chunk download, unpin, bounded re-pin), `reap_retired_checkpoints`, `prune_event_log`, and `impl SharedCheckpointPort for RedisEventLogAdapter`.

`src/redis_engine/replay.rs` already coordinates replay with pruning: a cursor below `event_log_prune_floor` returns `RebootstrapRequired`, and a missing batch above the floor triggers a floor re-read that classifies the race as `RebootstrapRequired` or `ReplayGap`.

## Plan of Work

The Lua functions and Rust module described above are implemented. Remaining work is tests and delivery: unit tests appended to `checkpoint.rs` using the scripted transport in `src/redis_engine/publish.rs` (`test_support`), live scenarios appended to `tests/redis_event_log_live.rs`, then formatting, clippy, focused tests, commit, and PR.

## Concrete Steps

From the repository root:

    cargo test -p studiofs-meta --features redis --lib redis_engine
    cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored
    cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings
    cargo fmt -p studiofs-meta -- --check
    git diff --check

The live tests need a running Docker daemon; each test starts its own `redis:8.0.3` container. Without Docker they print `skipped` and pass vacuously, which does not count as evidence.

## Validation and Acceptance

Acceptance maps to the issue's completion criteria. Bootstrap and restart recovery: a published multi-chunk checkpoint is read back with matching bytes, SHA-256, version, head, and floor. Concurrent prune and replay: every replay page is contiguous or the reader gets `RebootstrapRequired`, then recovers from the checkpoint. Crash safety: a begin plus partial upload without commit is never visible, and the next publication retires it. Lag and expiration: pruning is bounded by the snapshot floor and the checkpoint; a stale cursor rebootstraps. Scale: chunk arithmetic covers 30 GiB-scale checkpoints within the 65,536-chunk bound, and replay pages stay within the existing 64-batch, 8 MiB limits.

## Idempotence and Recovery

Every step is safe to retry. Chunk uploads are idempotent. An interrupted publication leaves only a staging generation, which the next publication retires and the reaper reclaims. Tests use disposable containers.

## Interfaces and Dependencies

New public items in `studiofs_meta::redis_engine::checkpoint`: `CHECKPOINT_CHUNK_BYTES`, `MAX_CHECKPOINT_CHUNKS`, `CHUNK_UPLOAD_CONCURRENCY`, `MAX_REAP_CHUNKS`, `READER_PIN_TTL`, `MAX_EXCLUDED_CHECKPOINTS`, `chunk_count`, the `*_cmd` builders and `decode_*_reply` decoders, `LuaBeginCheckpoint`, `LuaCommitCheckpointReply`, `LuaPinnedCheckpoint`, `LuaReapReply`, `CheckpointReapSummary`, and the async functions `claim_checkpoint_lease`, `release_checkpoint_lease`, `publish_checkpoint`, `read_compatible_checkpoint`, `reap_retired_checkpoints`, `prune_event_log`. `RedisEventLogAdapter` gains `read_compatible_checkpoint`, `reap_retired_checkpoints`, and implements `SharedCheckpointPort`. `RedisEventLogAdapter::prune_event_log_step` and `bootstrap::prune_event_log_step` drop the Janitor lock arguments and return `LuaPruneReply` (now with `safe_target_floor`, `total_pruned_rows`, `advanced`).
