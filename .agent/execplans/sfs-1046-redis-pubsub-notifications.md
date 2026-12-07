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
`redis_engine/keyspace.rs`) carry ephemeral hints published inside the Lua
scripts with `pcall(redis.call, 'PUBLISH', ...)` after the script's writes.
Already implemented: event-batch publish, settings CAS and S3 settings update
publish `{"v":<version>,"e":<epoch>}` on `ch:meta` and report `notify_failed`.
Missing: file-lock acquire/renew/release do not publish on `ch:lock`; the
adapter has no subscription; nothing proves reconnect/missed-message
convergence or teardown against a live Redis.

`RedisPool::subscribe` / `RedisSubscriber::next_message`
(`redis_transport/connect.rs`) already open a dedicated Pub/Sub connection with
a periodic keepalive `PING` (half-open TCP detection) and return `Unavailable`
when the stream closes.

## Plan of Work

WU-A (Lua + lock builders). In `redis_engine/lua/studiofs_meta_v1.lua`,
`sfs_acquire_file_lock`, `sfs_renew_file_lock`, and `sfs_release_file_lock`
take one trailing ARGV, the `ch:lock` channel name, and in each commit closure,
after `lock_store`, run `pcall(redis.call, 'PUBLISH', ch, '{"i":<ino>,"g":<gen>}')`.
Refusals (blocked, not_held, fenced) publish nothing. Reply shapes stay
unchanged; a lock notify failure is not reported (the poll fallback covers it).
`redis_engine/file_locks.rs` builders gain a `channel: &str` argument and the
`SharedFileLockPort` impl passes `keys.ch_lock`.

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

- [x] WU-A Lua lock-channel publish (2026-12-07)
- [x] WU-B adapter subscription and diagnostics counters (2026-12-07)
- [x] WU-C live tests: 5 `pubsub_` tests pass on disposable Redis 8.0.3 (2026-12-07)
- [x] Protocol doc updated; fmt, clippy, `git diff --check` clean

## Decision Log

- Keep publish inside Lua (ADR 0020) rather than after `WAITAOF` in Rust:
  consistent with the existing `ch:meta` path; hints are never trusted.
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
