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
- [x] (2026-12-06) WU1 file-lock leases: Lua `sfs_read/acquire/renew/release_file_lock` and `sfs_prune_expired_locks` in `redis_engine/lua/studiofs_meta_v1.lua`, `redis_engine/file_locks.rs` (builders, strict decoders, ambiguity reconciliation, `SharedFileLockPort` impl), keyspace `locks:floor`, 6 live scenarios, unit tests, protocol doc §3.2 H, §4.6, §6.2.
- [x] (2026-12-06T19:37Z) WU2 generic fenced lease + Janitor lock: Lua section `SFS-1045 WU2` (`fenced_lease_*` helpers, `sfs_janitor_lock_{acquire,renew,release,validate,read}`) and `redis_engine/janitor_lock.rs` (builders, strict decoders, `SharedJanitorLockPort`, ambiguous-outcome reconciliation, barrier-confirmed grants). Evidence: `cargo test -p studiofs-meta --features redis --lib redis_engine`: 232 passed, 0 failed (15 janitor unit tests); `--test redis_event_log_live -- --ignored janitor`: 3 passed, 0 failed (Docker `redis:8.0.3`).
- [x] (2026-12-06T19:40Z) WU3 `SharedSessionPort` for `RedisEventLogAdapter` + `sfs_prune_expired_sessions` (`sfs_list_sessions`, bounded prune, ambiguous-outcome reconciliation, unit + live tests).
- [x] (2026-12-06T19:37Z) WU4 maintenance-activity probe: `snap:cleanup:lease_exp` and `gc:uploads:lease_exp` in `keyspace.rs` (teardown lists updated), Lua `maintenance_activity` helper and read-only `sfs_maintenance_activity`, `redis_engine/maintenance_probe.rs` (`RedisMaintenanceActivity`, `require_no_maintenance` → `ProtocolRejection::MaintenanceInProgress`, `RedisEventLogAdapter::maintenance_activity`). Evidence: lib `redis_engine` 232 passed; `--ignored maintenance`: 1 passed, 0 failed (idle, janitor, snapshot cleanup, object deletion, expired members, reason precedence).
- [x] (2026-12-06) WU5 documentation: protocol doc §4.7 (lease inventory with durable/ephemeral choice per family, time model, fencing, ambiguous outcomes, maintenance coordination) and corrections in §2.2, §2.3, §3.1, §3.2 H, §4.3, §4.6, §6.2. No code changed.
- [x] (2026-12-06) Integration of WU1–WU3 commits, two adversarial reviews, review fixes, final validation.

## Surprises & Discoveries

- Observation: The SFS-1045 plan was committed on `feature/sfs-1045-implement-redis-distributed-locks-fencing` (commit `2fbc0357`), one commit ahead of the `main` line this WU1 worktree was created from. WU1 fast-forwarded the worktree branch to that commit before editing.
  Evidence: `git merge --ff-only feature/sfs-1045-implement-redis-distributed-locks-fencing` in the worktree (clean tree, no other change).
- Observation: The in-memory reference releases the last holder by deleting the lease row, so its generation restarts at 1 on the next acquire. That conflicts with the requirement that generation stays strictly monotonic.
  Evidence: `release_file_lock` in `shared_metadata/tests.rs` calls `file_locks.remove(&ino)` on `DeleteAndNotify`.
- Observation: `cjson` decodes an empty JSON array as `{}`, so the Lua encoder writes `shared_owners` by hand.
  Evidence: `lock_encode` in the SFS-1045 section of `studiofs_meta_v1.lua`.
- Observation: The ExecPlan was absent from the worktree branch `worktree-agent-a79e7a89c6c7cfd71` (at `5d539f88`) although the brief named the feature branch as the base.
  Evidence: `docs/exec-plans/SFS-1045-redis-leases-fencing.md` exists only at `2fbc0357` on `feature/sfs-1045-implement-redis-distributed-locks-fencing`. The worktree branch was fast-forwarded to that commit before any edit; no content was changed by the fast-forward.
- Observation: Reconciling an unknown acquire or renew needs the stored record and the server time in one read, and no read-only Lua function existed for `gc:lock`.
  Evidence: Added `sfs_janitor_lock_read` (read-only, returns `none now` or `ok owner token expires now`) so liveness is judged by server `TIME`, not a client clock.
- Observation: The Lua number limit (`uint()` below 2^53) caps the fencing token below the reference `i64::MAX`.
  Evidence: `FENCED_LEASE_MAX_TOKEN = COUNTER_LIMIT - 1` in the Lua library; see the Decision Log.
- WU3 contract mismatch: `sfs_renew_session` checked the caller's fencing token only when `require_live` was set. The port calls it with `require_live = false`, so a live lease with a stale token renewed, which the port contract forbids. The token is now checked in both modes; the expiry-reacquire path (`token + 1`) is unchanged, and the bootstrap callers that pass `require_live = true` see no difference. PostgreSQL's renew already matches (`WHERE fencing_token = $4`).
- WU3 port close semantics: `sfs_close_session` refuses (`SESSION_FENCE_LOST`) for an absent or foreign session. The in-memory and PostgreSQL adapters treat that as a no-op, so the port maps the refusal to `Ok(())`.
- WU3 live-test false positive: the first draft of the listing refusal test matched `Storage { operation: "list_sessions" }`, and the Redis error "Function not found" (library not installed) also maps to that variant, so the test passed for the wrong reason. The test now also checks the `SESSION_LIMIT` detail text, and every live scenario creates its volume before use.

- WU5 contract review (documentation only): five code paths differ from the lease contract in §4.6 and §4.7. (a) `coordination/file_locks.rs` takes its renew instant after the port call returns. (b) The janitor port reconciles after any FCALL error, not only unknown transport classes. (c) The prefix install lock `layout:lock` is `SET NX PX`, which is key expiry (§1.2 forbids it). (d) `sfs_begin_destroy` and `sfs_execute_feature_cutover` are not in the library; `unlink_volume_keys` issues one `UNLINK` including `meta`. (e) File-lock same-owner re-acquire advances `generation`, unlike the janitor, so the "Same owner re-acquire extends without changing the token" line in Idempotence and Recovery describes the janitor only.
  Evidence: `coordination/file_locks.rs` `record_acquire`/`record_renew` call sites; `redis_engine/janitor_lock.rs` `reconcile_acquire` (`Err(error) => return reconcile_acquire(...)`); `redis_engine/bootstrap.rs` `install_layout_and_library` (`SET ... NX PX`); `grep sfs_begin_destroy` returns nothing in `lua/studiofs_meta_v1.lua`; `redis_engine/lua/studiofs_meta_v1.lua` `acquire_file_lock_validate` (`next.gen = next_lock_gen(...)` on same-owner shared acquire).
  Also found: the destroy list in §2.3 said 54 and 55 keys, and `locks:floor` was missing. Code has 57 fixed keys including `meta`. Fixed in the doc.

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
- Decision (WU1): A released last holder leaves a tombstone (no owners, `expires_at_ms` = release time, generation advanced) instead of deleting the row. Pruning removes it.
  Rationale: Deleting the row would reset the generation to 1 on the next acquire, which breaks strict monotonicity. This intentionally differs from the in-memory reference's `DeleteAndNotify` removal.
  Date/Author: 2026-12-06 / agent.
- Decision (WU1): The per-volume `locks:floor` STRING key records the largest generation of any pruned record. It is raised, never lowered. Acquire on a missing or pruned row starts from `max(row.generation, floor) + 1`.
  Rationale: Pruning must not lose the generation floor. A per-inode floor would need unbounded storage. A volume-wide floor costs a larger generation value but keeps storage bounded to one key.
  Date/Author: 2026-12-06 / agent.
- Decision (WU1): `sfs_read_file_lock` returns the server's `TIME` with the lease. Renew reconciliation checks fencing against that observed time, not the client clock.
  Rationale: Keeps every expiry decision on the server clock. Reconciliation then never mixes clocks.
  Date/Author: 2026-12-06 / agent.
- Decision (WU1): Acquire and renew both use `FCALL` plus `WAITAOF` through `execute_fcall_waitaof`. Their reconciled outcomes also call `ensure_aof_barrier`. Release does not.
  Rationale: Acquire grants exclusion, and renew advances the generation the client keeps, so a lost renew after a crash would leave the client fenced out. Release only removes a holder, and a lost release merely delays other clients until expiry.
  Date/Author: 2026-12-06 / agent.
- Decision (WU1): Only `Unavailable`, `NotDurable`, and `Cancelled` transport failures are unknown outcomes. `NotDispatched`, server errors, and configuration errors are definite and never trigger reconciliation.
  Rationale: `NotDispatched` proves nothing was sent. The other unknown-outcome classes are the cases where a write may have applied, which is what reconciliation exists for.
  Date/Author: 2026-12-06 / agent.
- Decision (WU1): Reconciliation never resends the write. The result is `Acquired` or `Renewed` only when the observed lease shows the owner holding it, and `Released` only when the owner is no longer listed. Otherwise the original error is returned.
  Rationale: Matches the task contract. A blind retry could repeat a takeover or a release after another holder won.
  Date/Author: 2026-12-06 / agent.
- Decision (WU1): `prune_expired_file_locks` is an inherent `RedisEventLogAdapter` method, not part of `SharedFileLockPort`.
  Rationale: The port has no pruning method, and pruning is maintenance. WU4 or the Janitor will schedule it.
  Date/Author: 2026-12-06 / agent.
- Decision: The fenced single-flight primitive (`fenced_lease_*` in the Lua library) is generic. Janitor wrappers are thin. SFS-1047 reuses the helpers with its own record keys and maintenance indexes, and must not copy the policy.
  Rationale: One policy implementation keeps the reference semantics of `coordination/leases.rs` in a single place.
  Date/Author: 2026-12-06T19:37Z / agent.
- Decision: The fencing-token ceiling is 2^53 − 1 (fail closed as `busy`), not `i64::MAX`.
  Rationale: Lua stores decimal values below 2^53. Refusing at the ceiling never reissues a retired token, which is the reference intent.
  Date/Author: 2026-12-06T19:37Z / agent.
- Decision: Acquire and renew return a token only after `ensure_aof_barrier` confirms the write. A failed barrier returns an error, and the holder never receives a token.
  Rationale: A grant that is lost after a crash could let two holders coexist. The lease then lapses at its TTL, which is safe.
  Date/Author: 2026-12-06T19:37Z / agent.
- Decision: Ambiguous outcomes are resolved by the read-only `sfs_janitor_lock_read`, never by re-sending the write. If that read also fails, the original error is returned. Release reports `true` for an expired record with the caller's owner and token, which also covers a naturally lapsed lease. That case is harmless: the record holds no live lease.
  Rationale: Matches the brief's contract. Re-sending a write could act on a successor's lease.
  Date/Author: 2026-12-06T19:37Z / agent.
- Decision: Maintenance-activity index maintenance is a writer contract for SFS-1047, not enforced by the probe. The probe reads only `gc:lock` and two ZSET indexes, each with one `ZRANGEBYSCORE LIMIT 0 1`.
  Rationale: O(log N) probe cost. `snap:cleanup` and `gc:uploads` are never scanned. The contract is documented in the protocol document (§3.2 G/H) and in the Lua comment.
  Date/Author: 2026-12-06T19:37Z / agent.
- Decision: `sfs_execute_feature_cutover` (SFS-1048) must call `maintenance_activity` inside its own script whenever maintain requirements change.
  Rationale: The check and the policy write must be atomic, as in `apply_locked_volume_protocol_update`.
  Date/Author: 2026-12-06T19:37Z / agent.
- Decision (WU3): `SharedSessionPort::renew_session` calls `sfs_renew_session` with `require_live = false`. An expired lease reacquires with `fencing_token + 1`. A closed record, or a token or owner mismatch, fails closed as `LeaseLost { lease_kind: "client_session" }`.
  Rationale: Matches the port doc comment, the in-memory adapter, and PostgreSQL. `require_live = true` stays for callers that must not reacquire.
  Date/Author: 2026-12-06 / agent.
- Decision (WU3): Ambiguous outcomes reconcile by re-reading the record, and the script is never re-sent. Renew is "applied" when the record still belongs to the caller, is live on the server clock, carries the held token or `token + 1`, has the requested policy epoch, and expires no earlier than the lease the caller already holds. The client cannot know the server's requested expiry, and clocks are never compared across hosts. The returned lease is the stored truth.
  Rationale: A lost renewal leaves the old, still-live expiry, which is safe to report as is. A renewal that applied always moves the expiry forward when the TTL is constant.
  Date/Author: 2026-12-06 / agent.
- Decision (WU3): Listing refuses above 256 records (`MAX_LISTED_SESSIONS`), typed as `Storage`. Pruning deletes at most 128 per call (`MAX_PRUNE_SESSIONS`); the port clamps a larger request and returns `Ok(0)` with no I/O for zero.
  Rationale: Sessions per volume are bounded by client slots, and every script call has a fixed upper bound on work and reply size.
  Date/Author: 2026-12-06 / agent.
- Decision (WU3): Pruning eligibility is `lease_expires_at_ms < now - retention`, for closed and lapsed records alike. It touches only `meta`, `sess:data` and `sess:exp`, never `client:ack`. An index member with no record is removed without being counted. A record whose lease disagrees with its score refuses the whole call.
  Rationale: The score is the lease expiry, so the ZSET range is the eligibility scan. Refusing on corruption is safer than deleting a record the index describes wrongly.
  Date/Author: 2026-12-06 / agent.
- Decision (WU3): `ClientSession.active` = stored `active` flag && `lease_expires_at_ms > server now`, computed from the listing's `TIME` reading.
  Rationale: Matches the PostgreSQL listing (`lease_expires_at > observed.as_of`) and never consults a client clock.
  Date/Author: 2026-12-06 / agent.
  Date/Author: 2026-12-06 / agent.

- Decision (WU5): Where code and the lease contract differ, the protocol doc states the contract and names the gap in place (§4.6 janitor reconciliation scope, §4.7.2 coordinator renew timer, §4.7.1 row 11 install lock). No code was changed.
  Rationale: WU5 is documentation only. Each gap is recorded so a follow-up can fix code or contract explicitly.
  Date/Author: 2026-12-06 / agent.

- Decision (review): Port session renewals advance the stored `policy_epoch` monotonically to the server epoch and refuse only an older server epoch or a lease newer than the request. Publication refreshes (`require_live`) keep the exact SFS-1014 epoch match.
  Rationale: The exact match made every heartbeat fail forever after a cutover bumped `publication_epoch`. PostgreSQL uses `GREATEST(policy_epoch, $5)`. Regression: `session_port_renew_advances_policy_epoch_after_cutover`.
  Date/Author: 2026-12-06 / agent.
- Decision (review): Every reconciled grant or release is reported only after `ensure_aof_barrier`: session register and renew, and file-lock release, joining file-lock acquire and renew and the Janitor lease.
  Rationale: The ambiguous path is exactly where `WAITAOF` failed, so an in-memory write may not be durable.
  Date/Author: 2026-12-06 / agent.
- Decision (review): An ambiguous Janitor release whose record still carries the caller's `(owner, token)` returns the original error. A record without them returns `false`.
  Rationale: A release tombstone and a natural expiry are indistinguishable from the record. Reporting `true` could claim a release that never happened, and a still-live record means the release did not apply.
  Date/Author: 2026-12-06 / agent.
- Decision (review, deferred): File-lock same-owner re-acquire, the single expiry for all shared holders, and the unbounded `shared_owners` list keep reference parity (`coordination/file_locks.rs` and PostgreSQL). One corrupt record at the head of an expiry index stops that prune (fail closed). File-lock and session pruning have no production scheduler yet, and `HeldFileLockTracker` starts its local deadline after the port call returns. These are follow-ups for the runtime wiring (SFS-1048) or the shared coordinator, not Redis-specific defects.
  Rationale: Changing shared semantics would diverge from the PostgreSQL backend and is outside this issue.
  Date/Author: 2026-12-06 / agent.

- Decision (PR review P1): `sfs_prune_expired_locks` writes `locks:floor` before its first `HDEL`.
  Rationale: Redis does not roll back a script that stops part-way. An overstated floor is safe, but a deleted record whose generation the floor does not yet cover would let a later acquire reissue it. Regression: `prune_script_raises_the_floor_before_deleting_records`.
  Date/Author: 2026-12-06 / agent.
- Decision (PR review P2): Janitor acquire, renew, and release classify failures at the transport, using the file-lock `execute_lock_write`. Only `Unavailable`, `NotDurable`, and `Cancelled` are reconciled. A refusal, server error, or malformed reply is returned unchanged. A reconciled renewal must also show an expiry past the caller's lease. A reconciled acquire returns `None` only when another owner holds a live lease, and otherwise returns the original error.
  Rationale: Reconciling after a confirmed refusal could read the caller's old, still-live lease and report a renewal that never happened. Regressions: `definite_refusals_are_returned_without_reconciliation`, `ambiguous_acquire_is_none_only_for_another_live_owner`, and the unextended case in `renew_not_held_is_none_and_ambiguous_renew_checks_the_same_token`.
  Date/Author: 2026-12-06 / agent.

- Decision (kilocode review of PR #1130): A reconciled file-lock renewal requires `generation > expected_generation`, because every applied renewal advances it. A lease still at the expected generation is the old lease. A reconciled session renewal requires an expiry strictly after the held lease. Session register and renew refuse a TTL below 1 ms before any command, so the script's deterministic refusal is never reconciled. `lock_read` validates holder fields against `kind` instead of normalizing them, and with the caller's `now` it refuses a live record without holders.
  Rationale: Reporting an unchanged lease as renewed lets the holder outlive its server expiry. Normalizing a malformed live record makes it read as free, and a conflicting grant then overwrites it. Regressions: `renew_unknown_outcome_is_not_renewed_when_generation_is_unchanged`, `renew_ambiguous_reply_with_unchanged_expiry_is_not_a_renewal`, `sub_millisecond_ttl_is_refused_before_any_command`, `file_lock_malformed_live_record_fails_closed` (confirmed red without the Lua change).
  Date/Author: 2026-12-06 / agent.
- Decision (kilocode review, rejected): Keep `VolumeKeys` field-based. It has no users outside `studiofs-meta`. The `redis` feature has not shipped. The compatibility rule covers persisted formats and the client support window, not the Rust API. SFS-1043 and SFS-1044 added fields the same way.
  Date/Author: 2026-12-06 / agent.

- Decision (kilocode second review of PR #1130): A reconciled file-lock renewal is accepted only on an exclusive row. On a shared row, another holder's acquire also advances `generation` and resets the shared expiry, possibly with a shorter TTL, so a shared renewal is never reconciled and the original error is returned. `lock_read` also refuses duplicate shared owners. Protocol §4.7.4 now describes the shared transport classifier and the strict renewal evidence.
  Rationale: Reconciliation must prove that this holder's renewal extended the lease. A corrupt duplicate holder would otherwise block the sole holder's exclusive upgrade until expiry. Regressions: `renew_unknown_outcome_on_shared_row_is_never_reconciled`, and a duplicate-owner case in `file_lock_malformed_live_record_fails_closed`.
  Date/Author: 2026-12-06 / agent.

- Decision (kilocode third review of PR #1130; supersedes the earlier file-lock acquire and renew reconciliation decisions): File-lock acquire and renew are never reconciled. An unknown outcome returns the original error, and the caller retries. A retried acquire is a new same-owner grant, with a new `generation` and expiry, not an idempotent replay. It is safe because the caller adopts the lease the retry returns. Renewal accepts the owner's own newer generation. Only release is still reconciled. The protocol doc now says that "not reconciled" is not "not applied": only `NotDispatched` and a script refusal prove that nothing was written.
  Rationale: Every grant on a row advances `generation` and resets the expiry: this renewal, a same-owner acquire, and on a shared row any holder's acquire. A read therefore cannot prove that this operation applied, or what expiry it set. `FileLockLeaseCoordinator` schedules from the requested TTL, so reporting another grant's shorter expiry could let the holder outlive the server lease. Regressions: `acquire_unknown_outcome_is_returned_without_reconciliation`, `renew_unknown_outcome_is_returned_without_reconciliation`.
  Date/Author: 2026-12-06 / agent.

## Outcomes & Retrospective

The Redis backend now provides fenced, server-clock file-lock leases, a renewable fenced Janitor lease built on a reusable single-flight primitive, the `SharedSessionPort`, and an O(log N) maintenance-activity probe for the SFS-1048 cutover. Two Haiku 5.5 adversarial reviews found a session epoch defect, missing durability barriers on reconciled outcomes, and an overconfident Janitor release reconcile. All three are fixed. Evidence (2026-12-06, Docker `redis:8.0.3`): `cargo test -p studiofs-meta --features redis --lib redis_engine` (263 passed) and the full `redis_event_log_live` file with `--ignored` (41 passed after the PR review fixes; 268 unit tests).

Remaining: the SFS-1047 record writers (snapshot leases, deletion claims, maintenance indexes), the SFS-1048 cutover script and runtime wiring (prune scheduling, `lock_is_held`), and SFS-1046 notifications.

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

A same-owner Janitor re-acquire extends the lease and keeps its token. A same-owner file-lock re-acquire advances `generation`, as the reference does. A renew retried after its reply was lost succeeds because the owner still holds the lease at an equal or newer generation. A release retried after success returns `NotHeld`, and the caller treats that as released when the returned state no longer lists it.
