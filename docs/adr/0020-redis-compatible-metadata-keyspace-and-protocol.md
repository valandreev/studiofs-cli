# Redis-Compatible Durable Metadata Keyspace and Transaction Protocol

Status: Proposed for Review. Builds on
[ADR 0018](0018-version-identities-and-capability-model.md),
[ADR 0019](0019-backend-neutral-shared-metadata-protocol.md),
[shared-metadata-protocol.md](../architecture/shared-metadata-protocol.md)
(shared metadata ports), and the feasibility evidence in
[redis-compatible-backend-feasibility.md](../architecture/redis-compatible-backend-feasibility.md)
(server qualification). Detailed key schemas, binary/JSON encodings, server-side Lua
function contracts, crash-recovery state machines, garbage-collection bounds,
and sample workload sizing live in
[redis-metadata-keyspace-protocol.md](../architecture/redis-metadata-keyspace-protocol.md).

## Context

StudioFS serves mounted foreground metadata operations from local `redb` and
uses a shared metadata backend for volume bootstrap, dense ordered event-batch
replication, monotonic allocators, server-clock leases, cross-client file
locks, and fenced maintenance (ADR 0019). The 0.2.7 release introduces a
Redis-compatible shared metadata backend alongside PostgreSQL.

A common RESP wire protocol does not guarantee the atomicity, isolation,
durability, or clock semantics StudioFS requires. The feasibility
spike (`run 20261206T013205Z-06857d`, 310 probe records) proved:

- **Redis OSS >= 8.0.3 and Valkey >= 8.1.3** satisfy atomic, isolated,
  crash-safe multi-key Lua publication when configured with
  `appendonly yes`, `appendfsync always`, `no-appendfsync-on-rewrite no`, and
  `maxmemory-policy noeviction`, verified at runtime by fail-closed
  `noeviction` checks and a same-connection `WAITAOF 1 0` durability gate.
- **Apache Kvrocks 2.12.1 is unsupported (NO-GO)** for the Lua-based
  publication protocol: Lua mutations are neither crash-atomic (`R1.5e-crash`,
  `R3.2`, `R2.3`) nor isolated from concurrent readers (`R3.3`), even with
  `rocksdb.write_options.sync yes`, and Kvrocks lacks `WAITAOF` (`R4.7`) and
  `SELECT` isolation (`R4.5`).
- **Redis Cloud and Redis Cloud Flex are uncertified** until the compatibility
  harness passes against a live account and both runtime fail-closed gates
  hold.
- Single-key 256 MiB checkpoints trigger `OOM` refusals (`R8.4`) or up to
  141.7 ms stalls (`R8.2`) on Redis/Valkey, whereas 1 MiB chunked checkpoints
  with pipeline depth 8 stay within 4.3–6.4 ms max PING stall and 356–357.4
  MiB container RSS in a 700 MiB cgroup (`R8.4`).

Before the transport or event publisher writes production metadata, the logical keyspace, atomic transaction protocol,
versioning rules, and memory bounds must be specified and reviewed.

## Decision

### 1. Target server scope and standard common primitives only

The Redis-compatible metadata protocol targets standalone **Redis OSS >= 8.0.3**
and **Valkey >= 8.1.3** for v1, using only standard Redis OSS / Valkey
primitives (`STRING`, `HASH`, `SET`, `ZSET`, `STREAM`, `FUNCTION LOAD`/
`FCALL`, `PUBLISH`, `TIME`, `UNLINK`, `INFO`, `CONFIG GET`, and `WAITAOF`;
core atomicity/durability/stream/lease primitives were validated in server qualification,
and remaining standard commands such as `UNLINK`, `XREVRANGE`, and `ZSCORE`
will be exercised in transport admission/event publication integration tests).

- No Kvrocks-only commands or extensions are permitted.
- `SharedBackendProfile::require(ServerSidePublicationFencing)` will fail
  closed on Kvrocks (detected in transport admission via `INFO server` reporting
  `kvrocks_version`). Reopening Kvrocks requires a separate
  `WATCH`/`MULTI`/`EXEC` crash-atomicity spike (feasibility §5.3).
- Redis Cloud / Flex deployments fail closed unless both `noeviction`
  (`CONFIG GET maxmemory-policy` or `INFO memory` `maxmemory_policy`) and
  per-publication `WAITAOF 1 0` (`numlocal >= 1`) succeed.

### 2. Tenant/volume namespace isolation with `{v:<vol_id>}` hash-tags and zero `KEYS *`

Every key carries a deployment-configurable prefix `P` (default `sfs:v1`) and
an explicit cluster hash-tag:

- **Global directory and layout registry** share `{global}` (`P:{global}:*`):
  layout component registry, monotonic volume ID counter, name/UUID indexes,
  and volume set.
- **All per-volume keys** share `{v:<vol_id>}` (`P:{v:<vol_id>}:*`): volume
  metadata, `format_info`, `settings`, `crypto:keys`, `proto`/`proto:hist`,
  `sess:*`, `counters`, `watermarks`, `events`, `receipts`, `trash:auth`
  (`trash_entry_authority`), `acl` (`acl_rules`), serving checkpoints
  (`chk:*`), Snapshot v2 catalog/reachability/leases (`snap:*`), payload GC
  state (`gc:*`), and file locks (`locks`, `locks:exp`).
- Co-locating every per-volume key under `{v:<vol_id>}` keeps every
  single-volume `FCALL` script single-slot for future Redis Cluster
  portability (volume create/destroy remain two-phase across `{global}` and
  `{v:<vol_id>}`).
- Every dynamic key family (`chk:blob:<gen>:<idx>` and
  `snap:proofs:<snap_id>`) is tracked in explicit volume-local indexes
  (`chk:index`, `chk:staging`, `chk:reap`, and `snap:cat`) so fenced,
  resumable `destroy` reclaims all keys in bounded `UNLINK` batches without
  ever calling `KEYS *` or full-DB `SCAN`.

### 3. Explicit fail-closed layout versioning with no silent upgrades

`P:{global}:layout` (`HASH`) stores the Redis-backend layout component
registry (`redis_core`, `redis_client_sessions`, `redis_checkpoint_encodings`,
`redis_event_publication_fence`, `redis_maintenance_fence`,
`redis_payload_gc`, `redis_snapshot_v2`, and `redis_lua_library`), mirroring
PostgreSQL's `studiofs_schema_components` under ADR 0018.

- Clients validate every component and the loaded `studiofs_meta_v1` Lua
  library version on connect and fail closed with typed reasons
  (`SchemaComponentMissing`, `SchemaComponentOutdated`,
  `SchemaComponentNewer`, `SchemaComponentUnknown`).
- Layout components and the `studiofs_meta_v1` Lua library are never
  upgraded or replaced silently on mount or write; they are installed and
  advanced only via explicit `studiofs init`, `studiofs load`, or
  `studiofs mupdate`.
- Shared volume format (`SHARED_VOLUME_FORMAT = 7`), per-volume
  `write_requirement` (`SHARED_WRITE_REQUIREMENT = 1`), `volume_protocol`,
  and the 0.2.5+ minor-line client support window apply identically across
  PostgreSQL and Redis-compatible backends.

### 4. Atomic validate-before-write Lua functions (`FUNCTION LOAD` + `FCALL`)

**0.3.1 amendment.** To keep the v1 library checksum compatible with 0.2.x
clients, [snapshot policy set and slot evaluation](../architecture/redis-metadata-keyspace-protocol.md#snapshot-policy-confirmation)
use `EVAL` with the same declared keys, validation rules and same-connection
durability gate. This requires permission to run `EVAL` for those operations.
All other v1 calls retain the installed functions.

Coarse-grained atomic domain operations from ADR 0019 execute as server-side
Lua functions in library `studiofs_meta_v1` via `FCALL` (persisted in AOF/RDB,
avoiding `EVALSHA` `NOSCRIPT` churn after restarts; server qualification `R1.7d`):

- **Declare every accessed key in `KEYS`.** High-fan-out entities (sessions,
  trash authority, receipts, ACL projection, inode references, reachability
  intervals, file locks, GC uploads) live in fixed volume-scoped `HASH`/
  `ZSET`/`STREAM` keys so every hot-path script declares a fixed `KEYS` list
  (`<= 20` keys; 19 fixed keys for `sfs_publish_event_batch`).
- **Validate all fences and read all required state before the first write.**
  Because Redis/Valkey Lua does not roll back partial writes on runtime error
  (`R1.4`), every function checks volume `state == "active"`, all publication fence
  publication fences (format version, `write_requirement`, `publication_epoch`,
  live server-`TIME` session lease + fencing token, idempotency receipt,
  `PAYLOAD_PUBLICATION_FENCED` upload state, settings expiry revision, trash
  CAS, receipt-removal guard, stream top ID, and reachability preconditions)
  or maintenance fences before issuing any mutating command. No error
  path is permitted after the first write.
- **Same-connection `WAITAOF 1 0` durability gate.** Every durable mutating
  call is pipelined with `WAITAOF 1 0 <timeout_ms>` on the same connection
  and accepted only when `numlocal >= 1` (`R4.10`). On a `duplicate` reply
  that performed zero writes (or after reconnecting and verifying via the
  prune-proof per-client acknowledgement index `P:{v:<vol_id>}:client:ack` or
  `receipts` that a batch survived on the server), the client issues a small
  idempotent `FCALL` write on that same connection (touching its live session
  heartbeat or, if closed, `sfs_touch_aof_barrier` writing a 1-byte
  `meta:aof_barrier` marker under `state == "active"`) before `WAITAOF` so
  AOF ordering confirms the earlier publication is on disk. After any
  reconnect, a client MUST verify durable proof in `client:ack` / `receipts`
  (republishing only when `client:ack` proves `last_acked_slot_seq == target - 1`,
  and never auto-republishing if proof is absent or ambiguous). Because
  `client_slot` is persisted locally across sessions, `client:ack` is never
  reclaimed by time or session expiry: only the owner's explicit
  `sfs_release_client_ack` (after confirming its final `slot_seq`) removes a
  field, and operator retirement deletes it too. Slot reservation seeds
  `client:ack[<slot>] = "0:0:0:0"`, so an absent field means a released or
  retired slot: publication rejects it and the client enters
  quarantine-and-rebootstrap recovery instead of a replay. Retired slots
  therefore cost no memory.
- **Server `TIME` for all leases; never key TTL for correctness.** All lease
  expirations compare against `redis.call('TIME')`. Redis key `EXPIRE`/
  `PEXPIRE` is never used as a fencing or durability mechanism.

### 5. Event stream with explicit `<version>-<seq>` IDs and ephemeral Pub/Sub

- Durable event history lives in `P:{v:<vol_id>}:events` (`STREAM`) with
  explicit IDs `<batch_version>-<seq_in_batch>` (`1`-based within each
  batch) and per-batch identity `bid` (`<client_slot>:<slot_seq>`), driven by
  the dense monotonic `version` counter in `P:{v:<vol_id>}:meta`.
- Bounded ordered replay first plans a response-bounded version range from a
  compact per-volume batch-size index (`P:{v:<vol_id>}:events:idx`, `HMGET`
  over `<= 64` versions recording event count and exact RESP wire bytes
  including stream IDs, bounded `cid <= 128 B`, field names, and framing)
  **before** reading stream payloads, enforcing simultaneous caps of `<= 64`
  batches, `<= 4,096` events, and `<= 8 MiB` total wire response bytes per
  page — aligned with the identical per-call publish ceiling (`<= 4,096`
  events, `<= 4 MiB` payload, `<= 8 MiB` exact wire bytes) so neither a
  single-batch page nor a multi-batch publication can exceed either limit —
  then fetches only that planned range via `XRANGE` without splitting a
  batch, returning `RebootstrapRequired` when `after < event_log_prune_floor`,
  `ReplayGap` on any missing version above the floor, and `EventTooLarge` if
  a single stored batch exceeds the page limit.
- Bounded maintenance-fenced pruning uses `XTRIM MINID <new_floor+1>-0` in
  steps of at most 64 batches, bounded by
  `min(checkpoint_version, min(snap:src_floor), min(snap:cuts))`.
- Change notifications (`P:{v:<vol_id>}:ch:meta`, `P:{v:<vol_id>}:ch:lock`)
  are strictly ephemeral hints. Scripts never publish. The client issues
  `PUBLISH` only after `WAITAOF 1 0` confirms the write is durable (or after
  the dedup AOF barrier), so a failed durable write wakes no peer. Payloads
  are `{"v":<version>}` (the confirmed write's last version) on `ch:meta` and `{"i":<ino>,"g":<generation>}`
  on `ch:lock`. A failed `PUBLISH` is reported (`notify_failed`) without
  failing the committed write (`R1.5e-notify-acl`), and every subscriber
  reconnect triggers a mandatory replay poll (`R7.3`).

### 6. Chunked multi-format serving checkpoints and O(batch) reachability

- Serving checkpoints (`serving_checkpoint_encodings`, baseline format 4 /
  schema 1 plus alternate encodings) are stored as immutable chunks of at
  most **1 MiB** (`P:{v:<vol_id>}:chk:blob:<gen>:<idx>`) written via fenced
  `FCALL sfs_put_checkpoint_chunk` (pipelined at depth 8), tracked per-index
  in `chk:parts` and `chk:staging`, and switched atomically via `chk:index`
  and `chk:active` under publication fencing and `chk:lease`. Readers
  pin active generations via server-`TIME` leases in `chk:readers` (with retry
  on missing chunk); retired generations move atomically to `chk:reap` and are
  reclaimed in bounded `UNLINK` batches (`<= 64` chunks per step).
- Snapshot object reachability (`snapshot_object_reachability`) uses
  incremental delta entries in `snap:iref` (`<ino>:<oid> -> 1`),
  `snap:refcnt`, `snap:reach:open`, and `snap:reach:hist` so
  `publish_event_batch` executes in **O(delta_objects_in_batch)** even for
  multi-gigabyte files, and Janitor pin checks execute in **O(batch)** without
  volume scans.

## Consequences

- **Implementation gate unlocked after review:** transport probing, event publication,
  and replay have an exact, unambiguous keyspace,
  encoding, and script contract grounded in server qualification evidence.
- **No silent data loss or eviction:** `noeviction` verification on every
  connection and poll cycle combined with per-publication `WAITAOF 1 0`
  closes the runtime-reconfiguration gap found in `R4.10`
  (`no-appendfsync-on-rewrite yes`), at ~0.02 ms median overhead.
- **RAM-bounded operation with explicit ceilings:** Chunked 1 MiB checkpoints,
  4 MiB publication caps, and 8 MiB / 64-batch replay pages keep peak server
  memory bounded on 1 GiB VPS deployments (`700 MiB` cgroup, `maxmemory`
  sized with process, overshoot, and AOF rewrite headroom), while explicitly
  marking 512 MiB cgroups and `BGREWRITEAOF` COW spikes as requiring
  measurement in the backend matrix.
- **Kvrocks deferred cleanly:** Because Kvrocks is rejected fail-closed at
  connect time rather than partially supported, the protocol avoids
  compromising atomic fencing or inventing unverified workarounds.
- **Cross-backend migration path defined:** Every 0.2.3–0.2.6 durable entity
  has an explicit Redis keyspace mapping aligned with the Dump v6 bump and
  legacy Dump v5 read path planned in volume import.
