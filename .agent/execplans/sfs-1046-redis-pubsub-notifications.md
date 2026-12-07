# SFS-1046: Redis Pub/Sub metadata and file-lock notifications

This ExecPlan is a living document maintained per `.agent/PLANS.md`.

## Purpose / Big Picture

StudioFS clients sharing a volume through the Redis metadata backend must notice
peer metadata publications, VolumeSettings / `umeta` S3 updates, and file-lock
changes promptly, without waiting for the normal poll interval, while Pub/Sub
stays a best-effort hint and durable Redis state stays the source of truth.
After this change a `RedisEventLogAdapter` built from a `RedisPool` implements
`SharedChangeNotificationPort`, so the backend-neutral loops
`run_metadata_notification_loop` / `run_file_lock_notification_loop`
(`crates/studiofs-meta/src/shared_metadata/coordination/notifications.rs`,
which already own reconnect backoff, idle fallback polling, the mandatory
safety refresh after reconnect, and cancellation) can run over Redis.

## Context and Orientation

ADR 0020 section 5 fixes the design: channels `P:{v:<vol>}:ch:meta` and
`P:{v:<vol>}:ch:lock` (`VolumeKeys::ch_meta` / `ch_lock` in
`redis_engine/keyspace.rs`) carry ephemeral hints. The client publishes each
hint with `PUBLISH` only after `WAITAOF 1 0` confirms the write is durable
(`redis_engine/notifications.rs::publish_hint`); Lua scripts never publish
(review P1, see Decision Log). Event-batch, settings CAS, S3 settings, and
file-lock grants, renewals, and releases all publish this way. The adapter has
a subscription; nothing yet proves reconnect/missed-message convergence or
teardown against a live Redis (covered by the WU-C live tests).

`RedisPool::subscribe` / `RedisSubscriber::next_message`
(`redis_transport/connect.rs`) already open a dedicated Pub/Sub connection with
a periodic keepalive `PING` (half-open TCP detection) and return `Unavailable`
when the stream closes.

## Plan of Work

WU-A (hints out of Lua, client side). No script publishes. The ch:meta
`{"v":N}` hint (event batch, settings CAS, S3 settings) and the ch:lock
`{"i":N,"g":N}` hint (acquire `Acquired`, renew `Renewed`, release `Released`)
are sent by `publish_hint` only after the durable outcome is known to be Ok.
Blocked, not-held, lost, and refused outcomes publish nothing. Script reply
shapes keep their arity; the notify slot is a literal `0`.

WU-B (subscription). New `redis_engine/notifications.rs` implements
`SharedChangeNotificationPort for RedisEventLogAdapter`. The adapter gains an
optional `Arc<RedisPool>` set by `from_pool`; an adapter built with `new` over
a custom transport returns `UnsupportedCapability` from `subscribe`. The
subscription maps `next_message` to `ChangeNotification`, bounded by the call
context (deadline -> `DeadlineExceeded`, cancel -> `Cancelled`, transport
failure -> mapped error so the loop reconnects). Payload decoding: meta
`{"v":N,...}` -> `observed_version: Some(N)`, else `None`; lock `{"i":N,...}`
-> `ino: Some(N)`, else `None` (broad invalidation). Payloads are never trusted
as data. Diagnostics count opened subscriptions, received messages, and
malformed payloads.

WU-C (live tests) in `crates/studiofs-meta/tests/redis_event_log_live.rs`,
using the file's existing disposable Redis harness (instance-global Function
libraries forbid the shared `.env` Redis): peer publish, settings CAS, and lock
acquire/release wake a subscriber; a killed Pub/Sub connection surfaces an
error, a publish while disconnected is missed, and resubscribe plus
`read_head_state` converges; dropping a subscription leaves no `pubsub`
client in `CLIENT LIST`.

## Progress

- [x] WU-A Lua lock-channel publish (2026-12-07), superseded by the review P1
  fix below (hints moved out of Lua)
- [x] Review P1 fix (2026-12-07): all hint publication moved out of Lua into
  Rust after the WAITAOF-confirmed outcome; unit tests cover durable-then-hint
  ordering, no hint on a non-durable write, failed hint with `notify_failed`,
  and no hint for a blocked acquire
- [x] WU-B adapter subscription and diagnostics counters (2026-12-07)
- [x] WU-C live tests: 5 `pubsub_` tests pass on disposable Redis 8.0.3 (2026-12-07)
- [x] Protocol doc updated; fmt, clippy, `git diff --check` clean

## Decision Log

- Publish hints from the client after the durable outcome, never inside Lua
  (review P1, 2026-12-07). The original choice (publish inside Lua, before
  `WAITAOF`) woke peers even when `WAITAOF` then failed and the writer got an
  error, so peers reacted to a write that never confirmed durability. Every
  hint now follows `WAITAOF` (or the dedup AOF barrier) returning `numlocal >=
  1`. Cost: a client that crashes between the write and the `PUBLISH` leaves
  peers to the poll fallback, which the design already requires. Hints stay
  untrusted: payloads are never data.
- Renew notifies like PostgreSQL; prune of expired locks does not.
- Subscription needs a concrete `RedisPool`; the transport trait is unchanged
  to avoid touching seven test transports.

## Outcomes & Retrospective

Evidence: `cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored file_lock pubsub_`
12 passed (5 new Pub/Sub, 7 existing file-lock); `--lib redis_engine` 271 passed;
clippy `-D warnings` clean. The subscription does not emit `Reconnected`: like
PostgreSQL, the generic loop runs its safety refresh after every subscribe.
Remaining (later issues): wiring the Redis adapter into a mounted engine so the
notification workers actually run over Redis.

Review P1 fix evidence (2026-12-07): `cargo test -p studiofs-meta --features redis --lib redis_engine` 274 passed;
`cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored pubsub_ file_lock publish settings`
17 passed (5 `pubsub_`, 7 file-lock, plus publish/settings live tests) on disposable Redis; clippy `-D warnings` clean; `rustfmt --check` clean on touched files.
