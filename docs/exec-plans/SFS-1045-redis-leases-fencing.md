# Redis distributed locks, fencing leases, and maintenance coordination (SFS-1045)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It is maintained in accordance with `.agent/PLANS.md`.

## Purpose / Big Picture

Several StudioFS clients can share one volume. In-memory mutexes protect only one process, and a bare Redis `SET NX` lock has no fencing token, so a stalled former holder can still write after its lock expires. After this change the Redis-compatible backend (crate `studiofs-meta`, feature `redis`) provides the same fenced, server-clock leases as the PostgreSQL backend:

- per-inode shared/exclusive file-lock leases (`SharedFileLockPort`) with a monotonic `generation`;
- a renewable global Janitor lease (`SharedJanitorLockPort`) with a monotonic `fencing_token`, replacing the PostgreSQL session advisory lock, so a crashed Janitor cannot block GC forever;
- the client session port (`SharedSessionPort`) over the existing session Lua functions, plus bounded pruning;
- a generic single-flight fenced-lease Lua primitive that the snapshot creation, cleanup, policy-evaluator, and per-object deletion leases (ported in SFS-1047) reuse;
- a maintenance-activity probe that the Redis feature cutover (SFS-1048) uses to return `MaintenanceInProgress` while a Janitor lease, snapshot cleanup lease, or `delete_pending` object lease is live.

You can see it working by running the live Redis tests listed under Validation. Two clients contend for one lock. A stalled holder loses its lease when the TTL expires. An expired owner's renew and release are refused once a newer holder has taken over. A retried acquire, renew, or release after an ambiguous reply converges.

## Progress

- [x] (2026-12-06) Read SFS-1045, its comment, the Redis protocol document §3.2 C/G/H and §4.6, the pure lease policy in `shared_metadata/coordination/{leases,file_locks}.rs`, the in-memory reference adapter, and the PostgreSQL cutover maintenance checks.
- [ ] WU1 file-lock leases (Lua + `redis_engine/file_locks.rs` + unit/live tests).
- [ ] WU2 generic fenced lease + Janitor lock (Lua + `redis_engine/janitor_lock.rs` + tests).
- [ ] WU3 `SharedSessionPort` for `RedisEventLogAdapter` + `sfs_prune_expired_sessions`.
- [ ] WU4 maintenance-activity probe + lease indexes in the keyspace.
- [ ] WU5 documentation: lease inventory with durable/ephemeral choices, time model, ambiguous outcomes.
- [ ] Integration, adversarial review, final validation.

## Surprises & Discoveries

(none yet)

## Decision Log

- Decision: Every expiry decision is made inside a Lua function using `redis.call('TIME')`. Clients never compare their own clocks with each other or with Redis.
  Rationale: Satisfies "do not rely on wall-clock alignment across client hosts". A standalone server has one clock, and a single script is atomic.
  Date/Author: 2026-12-06 / agent.
- Decision: Lease records are durable hash fields, with no key `EXPIRE`. A released or expired single-flight lease stays as a tombstone that keeps its `fencing_token`, and file-lock `generation` survives on the record.
  Rationale: Key expiry would erase the token, and the next holder would restart at 1. That would let a stale holder's token match again.
  Date/Author: 2026-12-06 / agent.
- Decision: Grants (file-lock acquire, Janitor acquire) are acknowledged only after `WAITAOF 1 0` confirms them, as in event publication.
  Rationale: A lost grant after a crash would let two holders coexist.
  Date/Author: 2026-12-06 / agent.
- Decision: Pruning keeps its atomic single-script exclusion (SFS-1044). Volume init and load serialization keep the SFS-1043 identity reservation and init token. Neither gets a new lease.
  Rationale: Both are already mutually exclusive by construction. A lease would only add a failure mode.
  Date/Author: 2026-12-06 / agent.
- Decision: Pub/Sub notifications for lock changes belong to SFS-1046. This change does not publish them.
  Rationale: Issue split. Notifications are hints, not correctness.
  Date/Author: 2026-12-06 / agent.

## Outcomes & Retrospective

(pending)

## Context and Orientation

All code is in `crates/studiofs-meta`, compiled only with `--features redis`.

- `src/redis_engine/lua/studiofs_meta_v1.lua` is a Redis Function library (Lua 5.1). Each function validates first (Phase 1) and writes only after that (Phase 2), because Redis does not roll back after a runtime error. Refusals are `{"err", CODE, ...}`. `now_ms()` reads server `TIME`. Numbers above 2^53 are stored as decimal strings (`cjson` keeps 14 digits).
- `src/redis_engine/lua_library.rs` embeds the source, builds `FCALL` commands, decodes replies, and maps refusal codes in `mapped_refusal`.
- `src/redis_engine/keyspace.rs` names every key (`VolumeKeys`). Existing relevant fields: `locks`, `locks_exp`(if present), `gc_lock`, `gc_uploads`, `snap_cleanup`, `sess_data`, `sess_exp`.
- `src/redis_engine/checkpoint.rs` is the model for a port implementation on `RedisEventLogAdapter` (transport, deadlines, ambiguous-outcome reconciliation, `ensure_aof_barrier`).
- `src/redis_engine/bootstrap.rs` already has `register_session`, `renew_session`, `close_session`.
- Reference semantics: `src/shared_metadata/coordination/file_locks.rs` (`evaluate_file_lock_acquire/renew/release`, `is_file_lock_owner_fenced`) and `src/shared_metadata/coordination/leases.rs` (`evaluate_exclusive_lease_acquire/renew/release`). The in-memory adapter in `src/shared_metadata/tests.rs` shows how a port maps onto them. The Lua must reproduce these decisions exactly.
- PostgreSQL cutover gate: `src/pg_engine/volume_protocol.rs` `apply_locked_volume_protocol_update`.

## Plan of Work

WU1–WU4 are independent and touch disjoint regions of the shared files. WU5 follows them. Each WU adds focused unit tests (mock transport) and live scenarios in `tests/redis_event_log_live.rs`.

## Validation

    cargo fmt --all
    cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings
    cargo test -p studiofs-meta --features redis --lib redis_engine
    cargo test -p studiofs-meta --features redis --lib shared_metadata
    cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored
    git diff --check

## Idempotence and Recovery

Same owner re-acquire extends without changing the token. A renew retried after its reply was lost succeeds because the owner still holds the lease at an equal or newer generation. A release retried after success returns `NotHeld`, and the caller treats that as released when the returned state no longer lists it.
