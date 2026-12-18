# Redis-Compatible Durable Metadata Keyspace and Transaction Protocol

> **Status:** Proposed for Review. See
> [ADR 0020](../adr/0020-redis-compatible-metadata-keyspace-and-protocol.md) for
> the architecture decision summary,
> [shared-metadata-protocol.md](./shared-metadata-protocol.md) (ADR 0019) for
> the backend-neutral port contracts, and
> [redis-compatible-backend-feasibility.md](./redis-compatible-backend-feasibility.md)
> for the underlying server-semantics evidence.
>
> **Execution gate:** Server qualification completed with a conditional **GO** for
> **Redis OSS >= 8.0.3** and **Valkey >= 8.1.3** and a **NO-GO** for
> **Apache Kvrocks 2.12.1**. Production event publication and replay
> must not write production Redis metadata until review of this specification
> is complete.

---

## 1. Scope, Supported Servers, and Validated Primitives

### 1.1 Target servers and fail-closed admission

Every requirement below is constrained to primitives proven in server qualification
reference run `20261206T013205Z-06857d`
([2026-12-06-full-run-summary.md](./redis-compat-evidence/2026-12-06-full-run-summary.md)):

| Deployment | Status | Required configuration / admission gate |
| --- | --- | --- |
| Self-hosted **Redis OSS >= 8.0.3** (standalone v1) | **Supported** | `appendonly yes`, `appendfsync always`, `no-appendfsync-on-rewrite no`, `maxmemory-policy noeviction`, sized `maxmemory` + headroom, DB 0 or dedicated DB. Runtime fail-closed `noeviction` (every connection & poll cycle) + per-publication `WAITAOF 1 0`. |
| Self-hosted **Valkey >= 8.1.3** (standalone v1) | **Supported** | Identical to Redis OSS >= 8.0.3. |
| **Apache Kvrocks 2.12.1** | **Unsupported (NO-GO)** | Lua publication is neither crash-atomic (`R1.5e-crash`, `R3.2`, `R2.3`) nor isolated (`R3.3`) even with `rocksdb.write_options.sync yes`; `WAITAOF` is unsupported (`R4.7`); `SELECT` does not isolate (`R4.5`). Will be rejected fail-closed in transport admission via `INFO server` (`kvrocks_version`) and `SharedBackendProfile::require(ServerSidePublicationFencing)`. |
| **Redis Cloud / Redis Cloud Flex** | **Not certified** | Fails closed unless both `noeviction` (`CONFIG GET` or `INFO memory`) and same-connection `WAITAOF 1 0` (`numlocal >= 1`) succeed, and the server qualification harness passes against a live account. Flex flash-tier memory behavior is unmeasured. |

**ACL admission note (`R4.6`):** server qualification `R4.6` proved that a restricted
`app` ACL user denied `CONFIG GET` and `INFO` cannot verify `noeviction` even
though `WAITAOF 1 0` succeeds. Therefore, the Redis/Valkey ACL user used by
StudioFS read-write clients MUST be granted either `INFO memory` (minimum
least-privilege permission; exact minimal ACL grant to be verified in
transport admission) or `CONFIG GET maxmemory-policy`. If neither is readable,
read-write mounts MUST fail closed.

### 1.2 Permitted primitives

Only standard Redis OSS / Valkey commands may be used (core atomicity,
durability, stream, and lease primitives were directly validated in server qualification;
standard collection/reclamation commands not individually probed in
`tools/redis-compat` — `UNLINK`, `XREVRANGE`, `SREM`, `ZSCORE`, and
`ZRANGEBYSCORE` — will be covered in transport admission/event publication integration tests):

- **Data structures & scalar/collection ops:** `STRING` (`GET`, `SET`, `INCR`,
  `EXISTS`), `HASH` (`HGET`, `HMGET`, `HGETALL`, `HSET`, `HDEL`, `HEXISTS`,
  `HINCRBY`), `SET` (`SADD`, `SREM`, `SISMEMBER`, `SMEMBERS`), `ZSET`
  (`ZADD`, `ZREM`, `ZSCORE`, `ZRANGE`, `ZRANGEBYSCORE`, `ZREMRANGEBYSCORE`),
  `STREAM` (`XADD`, `XRANGE`, `XREVRANGE`, `XTRIM MINID`), and `TYPE`.
- **Server-side scripting:** `FUNCTION LIST`, `FUNCTION LOAD` (never with
  `REPLACE`; only explicit `init`/`load`/`mupdate` load it), and `FCALL`
  (library `studiofs_meta_v1`, persisted across restarts; `R1.7d`).
  StudioFS 0.3.1 uses `EVAL` for [policy confirmation and slot admission](#snapshot-policy-confirmation).
- **Clocks, diagnostics & durability:** `TIME` (inside scripts for all
  leases), `CONFIG GET`, `INFO`, and `WAITAOF 1 0 <timeout_ms>` (pipelined on
  the same connection after every durable write; `R4.10`).
- **Ephemeral notifications:** `PUBLISH` (issued by the client only after
  `WAITAOF` confirms the write is durable, never inside a script;
  `R1.5e-notify-acl`), `SUBSCRIBE` / `UNSUBSCRIBE`.
- **Reclamation:** `UNLINK` (async non-blocking key deletion).

**Forbidden:**

- Kvrocks-only commands or namespace extensions.
- `KEYS *` or full-database `SCAN` in any normal, replay, prune, GC, or
  `destroy` path.
- Key expiry (`EXPIRE` / `PEXPIRE`) as a correctness, durability, or fencing
  mechanism (`R4.3` proves keyspace counters include expired keys and TTL is
  not a fencing primitive).
- `MULTI`/`EXEC` without `WATCH` for atomic multi-key mutations (`R1.1`
  proves runtime command errors inside `MULTI`/`EXEC` do not roll back).

---

## 2. Namespace Isolation, Hash-Tags, and Layout Versioning

### 2.1 Prefix grammar and cluster hash-tag isolation

Every key is prefixed by a deployment-configured namespace prefix `P`:

- Default: `P = "sfs:v1"`.
- Validation rule: non-empty ASCII (`[A-Za-z0-9:._-]`, length 1..=64), no
  whitespace, no `{` or `}` characters (so the protocol controls the sole
  cluster hash-tag).
- Multi-tenant deployments on a shared Redis/Valkey instance avoid key
  collisions by assigning distinct prefixes `P` (or distinct DB indexes on
  servers where `SELECT` isolation is verified; DB 0 is default). Key
  prefixes alone provide **namespace separation, not access-control
  isolation**: enforcing tenant security boundaries on a shared instance
  requires per-tenant Redis/Valkey ACL key-pattern rules (`~<P>:*`) or
  dedicated server instances.

Every key contains exactly one hash-tag:

1. **Global deployment keys:** `P:{global}:<suffix>` — all global directory
   and layout-registry keys share `{global}`.
2. **Volume-scoped keys:** `P:{v:<vol_id>}:<suffix>` — every key belonging to
   volume `<vol_id>` (`i64 > 0`, decimal ASCII) shares `{v:<vol_id>}`.

**Cluster scope note:** v1 targets standalone Redis OSS / Valkey (server qualification
did not test Redis Cluster). Co-locating all per-volume keys under
`{v:<vol_id>}` and declaring every key in `KEYS` keeps all single-volume
`FCALL` scripts single-slot for future Redis Cluster portability (`R3.1`
passes undeclared on standalone Redis/Valkey, so declared `KEYS` is enforced
specifically for portability and auditability). Global volume `init` and
`destroy` execute as explicit two-phase `{global}` + `{v:<vol_id>}` steps.

### 2.2 Explicit layout component registry (no silent upgrades)

`P:{global}:layout` (`HASH`) is the Redis-backend counterpart to PostgreSQL's
`studiofs_schema_components` (ADR 0018, `crates/studiofs-meta/src/version.rs`).
Each field maps a component name to `<version>:<sha256_hex_16>:<applied_at_unix_ms>`:

| Component name | Initial version | Scope |
| --- | --- | --- |
| `redis_core` | `1` | Global directory, volume `meta`, `meta:aof_barrier`, `format_info`, `settings`, `crypto:keys`, `counters`, `events`, `events:idx`, `client:ack`, `receipts`, `receipts:ver`, `trash:auth`, `acl`, `locks`, `locks:exp`, `locks:floor` |
| `redis_lua_library` | `1` | `studiofs_meta_v1` Redis Function library revision & checksum |
| `redis_client_sessions` | `1` | `sess:data`, `sess:exp`, server-`TIME` session leases |
| `redis_checkpoint_encodings` | `1` | Chunked multi-format `chk:*` manifests, active index, staging/parts/readers/reap indexes, and blobs |
| `redis_event_publication_fence` | `1` | publication fence `volume_protocol`, `publication_epoch`, and atomic Lua publication fence |
| `redis_maintenance_fence` | `1` | maintenance capability/epoch fence for GC, prune, and snapshot cleanup |
| `redis_payload_gc` | `1` | Upload ledger (`gc:uploads` and its `gc:uploads:lease_exp` expiry index and `gc:uploads:open` reconcile index), GC candidates (`gc:cand`), deletion fences (`gc:fences`), `watermarks`, `gc:lock`, `gc:sweep`, `gc:reconcile_cur`, `gc:frags` |
| `redis_snapshot_v2` | `1` | Snapshot catalog, cuts, source floors, O(batch) reachability, jobs, cleanup (`snap:cleanup` and its `snap:cleanup:lease_exp` expiry index), mount leases, artifacts/attempts/proofs, policies |

**Fail-closed rules (no silent layout or script upgrades):**

- On every connect / bootstrap, the client reads `HGETALL P:{global}:layout`
  and `FUNCTION LIST LIBRARYNAME studiofs_meta_v1`:
  - Missing required component or missing `studiofs_meta_v1` library ->
    `SchemaComponentMissing` (refuse mount; provisioning required).
  - `found < min_supported` -> `SchemaComponentOutdated` (refuse mount;
    explicit `studiofs mupdate` required).
  - `found > current` -> `SchemaComponentNewer` (refuse mount; binary
    upgrade required).
  - Unrecognized component in `P:{global}:layout` -> `SchemaComponentUnknown`
    (fail closed).
- **No silent upgrades on mount:** Mounting, reading, or writing NEVER mutates
  `P:{global}:layout`, NEVER runs `FUNCTION LOAD REPLACE`, and NEVER upgrades
  `metadata_format_version`. Only explicit `studiofs init`, `studiofs load`,
  or `studiofs mupdate` may install or advance layout components and the
  `studiofs_meta_v1` function library.
- **0.2.5+ client support window:** Per
  [persisted-format-compatibility.md](../persisted-format-compatibility.md),
  `SHARED_VOLUME_FORMAT = 7`, `SHARED_WRITE_REQUIREMENT = 1`,
  `EVENT_CODEC_WIRE`, and `BASELINE_SERVING_CHECKPOINT_FORMAT = 4` /
  `BASELINE_SERVING_CHECKPOINT_SCHEMA = 1` are shared identically with
  PostgreSQL.

### 2.3 Fenced, resumable `destroy` without `KEYS *`

A volume has **57 fixed static keys** (`meta` plus **56** others, enumerated
explicitly below; `VolumeKeys::all_volume_keys` in `redis_engine/keyspace.rs`
returns the same set) plus exactly **two dynamic key families**:

1. **Checkpoint chunk blobs:** `P:{v:<id>}:chk:blob:<gen>:<idx>` — every
   live, in-flight, or pending-reap `(gen, chunk_count)` is tracked in
   `chk:index`, `chk:staging`, and `chk:reap`.
2. **Snapshot payload proof hashes:** `P:{v:<id>}:snap:proofs:<snap_id>` —
   every snapshot ID is tracked in `snap:cat`.

To destroy volume `<id>` safely without `KEYS *` or `SCAN`, with full crash
resumability:

1. **Fence volume (`FCALL sfs_begin_destroy` + `WAITAOF 1 0`):** Atomically
   verifies no live `client_sessions` (`lease_expires_at_ms > now_ms`, unless
   `--force`) and sets `meta.state = "destroying"`. Because **every**
   mutating function in `studiofs_meta_v1` checks `meta.state == "active"`,
   no concurrent writer, session, lock, allocator, checkpoint, or Janitor can
   recreate keys after this point. Global indexes (`vol:names`, `vol:uuids`,
   `vols`) remain intact until step 5 so a crashed destroy can be resumed by
   name or ID.
2. **Reclaim checkpoint chunks:** Enumerate all `(gen, chunk_count)` from
   `chk:index`, `chk:staging`, and `chk:reap`; `UNLINK` chunk keys
   `P:{v:<id>}:chk:blob:<gen>:<idx>` in bounded batches of **<= 64 keys** per
   command.
3. **Reclaim snapshot proofs:** Enumerate all `snap_id` from `snap:cat`;
   `UNLINK` `P:{v:<id>}:snap:proofs:<snap_id>` in bounded batches of
   **<= 64 keys**.
4. **Reclaim all 55 non-`meta` static keys explicitly (no wildcards):**
   `UNLINK` the explicit list:
   `format_info`, `settings`, `crypto:keys`, `proto`, `proto:hist`,
   `meta:aof_barrier`, `sess:data`, `sess:exp`, `counters`, `watermarks`,
   `events`, `events:idx`, `client:ack`, `receipts`, `receipts:ver`,
   `trash:auth`, `acl`,
   `chk:lease`, `chk:index`, `chk:active`, `chk:staging`, `chk:parts`,
   `chk:readers`, `chk:reap`,
   `snap:cat`, `snap:cuts`, `snap:src`, `snap:src_floor`, `snap:iref`,
   `snap:refcnt`, `snap:reach:open`, `snap:reach:hist`, `snap:reach:batches`,
   `snap:reach:init`, `snap:jobs`, `snap:jobs:q`, `snap:cleanup`,
   `snap:cleanup:q`, `snap:cleanup:lease_exp`, `snap:mounts`,
   `snap:mounts:exp`, `snap:art`, `snap:art:att`, `snap:policy`,
   `snap:policy:slots`,
   `gc:lock`, `gc:uploads`, `gc:uploads:lease_exp`, `gc:uploads:open`, `gc:cand`,
   `gc:fences`, `gc:sweep`,
   `gc:reconcile_cur`, `gc:frags`, `locks`, `locks:exp`, `locks:floor`
   *(56 static non-`meta` keys; issued in one `UNLINK` call <= 64 keys).*
5. **Finalize volume removal:** `UNLINK P:{v:<id>}:meta`, then remove `<id>`
   from `P:{global}:vol:names`, `P:{global}:vol:uuids`, `P:{global}:vols`, and
   `P:{global}:vol:init_owner`,
   followed by `WAITAOF 1 0 <timeout_ms>`.

*Implementation status:* `sfs_begin_destroy` is in
`studiofs_meta_v1` and refuses while any session lease in `sess:exp` is live
(there is no `--force` yet). The admin `delete_volume`
(`redis_engine/metadata_admin.rs`) follows steps 1–5 with one deviation: step 4
also keeps `format_info`, which is removed together with `meta` after the
`{global}` identity release, so a retried delete can still verify the volume
identity. `WAITAOF` is not issued. `studiofs init` uses the same delete to
reclaim a registration whose init or `load` stopped before its checkpoint, after
a 5-minute grace period by server time. With `meta`, `sfs_begin_destroy` in
`reclaim` mode checks an unpublished checkpoint (any head: an interrupted load
leaves the restored tail), no live session (a running load holds one),
and the stage age (`settings.updated_at_ms`) in the same call that sets
`destroying`; a seeded volume replies `seeded` with no writes. Without `meta`,
the reservation age (`vol:init_owner` `at:<id>`) gates `recover_volume_init`,
which fences any staging before it releases the reservation.

*destroy semantics full destroy:* a Redis volume uses the same S3 layout as a
PostgreSQL one: data prefix `<name>/objects/` (recorded by `studiofs init`)
and ownership marker `<name>/.studiofs-volume`. `studiofs destroy` deletes only
that prefix and then the marker, refusing before any write when the stored
prefix is not the canonical `<name>/objects/`. The destroy-mode `sfs_begin_destroy` (4 keys,
adding `format_info`) refuses unless `format_info` equals the bytes the
operator confirmed, and records the fencing mode as `meta.destroying_by`
(`destroy` or `reclaim`; a destroy adopts a reclaim fence). Reclaim mode
replies `seeded` for a `destroying` volume whose `destroying_by` is not
`reclaim`, so it never acts on a full destroy's fence. Payload ownership is
decided on registry entries read after the fence. There is no destroy claim or
lease: the marker is removed only after the payload deletes return, but two
concurrent destroys of one volume with a same-name replacement initialized
between them can reach the replacement's `<name>/objects/` (the known limit
shared with PostgreSQL, documented in the user guide); `sfs_release_volume_identity` keeps its atomic owner,
name and UUID checks. Step 5's `UNLINK` of `meta` + `format_info` runs only after
the identity checks and the abort of any staged init token.

---

## 3. Complete Keyspace Registry and Encodings (0.2.3–0.2.6 Baseline)

**Numeric precision invariant:** Redis Lua represents numbers as IEEE-754
`double` (exact integer range `0 .. 2^53 - 1 = 9,007,199,254,740,991`).
Monotonic counters (`version`, `policy_epoch`, `fencing_token`, `generation`,
`revision`, Unix ms timestamps) are well within `2^53 - 1` and are validated
`< 2^53` before arithmetic. 64-bit `object_id` (`(namespace << 39) | counter`)
and `ino` values are always handled as opaque decimal strings inside Lua
(never converted to Lua `double`).

### 3.1 Global keys (`P:{global}:*`)

| Key | Type | Encoding / Fields | Invariants |
| --- | --- | --- | --- |
| `P:{global}:layout` | `HASH` | `<component> -> "<ver>:<sha16>:<applied_ms>"` | Fail-closed check on connect; no silent upgrades. |
| `P:{global}:vol:next_id` | `STRING` | Decimal `i64` (`>= 1`) | Monotonic `INCR`; volume IDs never reused. |
| `P:{global}:vol:names` | `HASH` | `<vol_name> -> "<vol_id>"` | Unique volume name constraint. |
| `P:{global}:vol:uuids` | `HASH` | `<vol_uuid_str> -> "<vol_id>"` | Unique volume UUID constraint. |
| `P:{global}:vols` | `SET` | Members: `"<vol_id>"` | Authoritative volume membership set. |
| `P:{global}:vol:init_owner` | `HASH` | `<vol_id> -> "<init_token>"`, `uuid:<vol_id> -> "<uuid>"`, `at:<vol_id> -> <server ms>` | Owner of the identity reservation; `sfs_release_volume_identity` removes the reservation (all three fields) only for the matching token. The UUID and reservation time let a later init reclaim a reservation that never staged. |
| `P:{global}:layout:lock` | `STRING` | Install-lock UUID token | Prefix-wide installer lock taken with `SET NX PX 60000` and released by token. **Key expiry, not a fenced lease.** See §4.7 (ephemeral choice and open conflict with §1.2). |

### 3.2 Volume-scoped keys (`P:{v:<id>}:*`)

#### A. Volume identity, settings, and cryptographic metadata

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:meta` | `HASH` | `volumes` + `metadata_state` | `volume_id`, `name`, `uuid`, `state` (`"active"` \| `"destroying"`), `metadata_format_version` (`7`), `write_requirement` (`1`), `publication_epoch` (u64, mirrors `proto.policy_epoch`, default `0`), `version` (u64 dense head, starts `0`), `checkpoint_version`, `checkpoint_generation`, `checkpoint_publication_state` (`"pending"` \| `"published"`), `checkpoint_sha256` (32B raw), `checkpoint_total_event_bytes`, `event_log_prune_floor`, `event_log_pruned_rows`, `total_event_payload_bytes`, `active_crypto_key_id`, `encryption_enabled` (`0`/`1`), `encryption_format_version`, `created_at_ms` | `checkpoint_version <= version`; `event_log_prune_floor <= checkpoint_version`; `version` advances densely by `+1` per batch; `event_log_prune_floor` never regresses. |
| `P:{v:<id>}:format_info` | `STRING` | `metadata_state.format_info` | Raw UTF-8 JSON bytes of `FormatInfo` | Contains S3 credentials; **never logged or formatted in `Debug`**. |
| `P:{v:<id>}:settings` | `HASH` | `metadata_state.volume_settings` | `revision` (u64, starts `0`), `payload` (raw UTF-8 JSON of `VolumeSettings`, zstd level 1..=19), `updated_at_ms`; while staged, `init_token`; after an abort, `fenced:<init_token>` = `1`, which refuses a delayed stage of that token (the slot may then hold only fence fields) | Updated via CAS on `revision`; matches `SetVolumeSettings` tags 19–21 and `umeta` `trash_days`. |
| `P:{v:<id>}:crypto:keys` | `HASH` | `volume_crypto_keys` | `<key_id_dec> -> JSON {"algorithm", "key_material_b64", "state": "active"}` | Written only by `sfs_activate_volume`, in the same script that commits `meta`. A stored field is never overwritten: an identical value is a no-op, a different one refuses with `VOLUME_CRYPTO_KEY_CONFLICT` (integrity) and writes nothing. `read_active_crypto_key` returns the record that `meta.active_crypto_key_id` selects, only when its `state` is `"active"`; `key_material` always redacted in `Debug`/CLI output. |
| `P:{v:<id>}:meta:aof_barrier` | `STRING` | — (Redis-only) | 1-byte marker (`"1"`) | Fallback idempotent write target before `WAITAOF 1 0` on a `duplicate` reply when the caller has no live session. |

**At-rest credential & key-material handling:** Consistent with PostgreSQL
(`pg_engine/schema.rs`), `format_info` (S3 credentials) and `crypto:keys`
(active volume key material) are stored inside the shared metadata store and
persisted in Redis/Valkey AOF/RDB files. Operators MUST protect the link with
TLS (`rediss://`, per [transport-encryption-contract.md](../transport-encryption-contract.md)),
restrict AOF/RDB directories to mode `0700` and AOF/RDB files to mode `0600`
on encrypted host volumes, and
treat Redis/Valkey ACL access as equivalent to PostgreSQL metadata DB access.
Payload-data encryption-at-rest remains at the S3 boundary per
[encryption-at-rest-contract.md](../encryption-at-rest-contract.md).

#### B. Volume protocol and policy history

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:proto` | `HASH` | `volume_protocol` | `policy_epoch` (`>= 1`), `write_requirement` (u16), `requirements_json`, `updated_by`, `updated_at_ms` | Absent pre-policy (`read_volume_protocol` returns `None`). Mirrors `meta.publication_epoch` & `meta.write_requirement` atomically. |
| `P:{v:<id>}:proto:hist` | `HASH` | `volume_protocol_history` | `<policy_epoch_dec> -> JSON {"write_requirement", "requirements", "changed_by", "changed_at_ms"}` | Append-only audit log of cutovers. |

#### C. Client sessions and leases

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:sess:data` | `HASH` | `client_sessions` | `<session_uuid> -> JSON {"owner", "build", "capabilities", "policy_epoch", "fencing_token", "heartbeat_at_ms", "lease_expires_at_ms", "active"}` | Server `TIME` lease-expiry field (no key `EXPIRE`). Default lease duration 60 s, heartbeat 15 s; the replication loop's inactive retention is 86,400 s, and the port's prune retention is caller-supplied. `fencing_token` (`>= 1`) increments on expiry-reacquire and on close. `sfs_list_sessions` refuses a table above 256 records (`MAX_LISTED_SESSIONS`), so a listing is always bounded. The port decodes every record strictly; unknown fields are an integrity error. |
| `P:{v:<id>}:sess:exp` | `ZSET` | `client_sessions` expiry index | Score: `lease_expires_at_ms`; Member: `<session_uuid>` | Bounded O(log N + K) `sfs_prune_expired_sessions`: `ZRANGEBYSCORE -inf (now - retention LIMIT 0 min(max_sessions, 128))`. A member whose record is missing is removed as an orphan and not counted. A member whose record disagrees with its score refuses the call (`session index mismatch`) rather than deleting. Also used for bounded active-session lookup in cutover. |

#### D. Monotonic counters and payload upload watermarks

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:counters` | `HASH` | `counters` | `next_client_slot` (i64 >= 1), `next_allocator_namespace` (i64 >= 1) | Atomic `HINCRBY`; never decremented or reused. |
| `P:{v:<id>}:watermarks` | `HASH` | `snapshot_payload_upload_watermarks` | `<payload_namespace_dec> -> "<acked_through_u64>"` (`<= 2^39`) | Monotonic `max(old, new)` only; **never regresses, never deleted**. |

#### E. Event log, idempotency receipts, trash authority, and ACL projection

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:events` | `STREAM` | `event_log` | Explicit ID: `<batch_version>-<seq_in_batch>` (`1`-based). Fields: `bv` (batch_version), `bid` (`<client_slot>:<slot_seq>`), `et` (u16 `event_type`), `ep` (raw binary `event_payload`, opaque to older clients), `cid` (`client_id`, bounded `<= 128` UTF-8 bytes), `cts` (`client_timestamp_ms`), `len` (byte len) | Dense `batch_version`; strict monotonicity enforced by `XADD` (`R7.7b`). |
| `P:{v:<id>}:events:idx` | `HASH` | — | `<batch_version_dec> -> "<event_count_u32>:<wire_bytes_u32>"` | Written atomically in `sfs_publish_event_batch` / `sfs_cas_volume_settings` and pruned atomically in `sfs_prune_event_log` (`HDEL <= 64` fields). `wire_bytes` is the **exact RESP2/RESP3 encoded byte length** of the batch's stream entries (including exact `len(ep)`, `len(cid)`, `len(bid)`, stream ID, all 7 field names/values, and RESP framing). Lets `read_event_page` enforce exact wire-byte and event-count caps **before** calling `XRANGE`. |
| `P:{v:<id>}:client:ack` | `HASH` | — (Redis durability index) | `<client_slot_dec> -> "<last_acked_slot_seq_u64>:<first_bv_u64>:<last_bv_u64>:<batch_count_u32>"` | Durable per-client-slot acknowledgement proof (~40 B per client slot). Not pruned by `sfs_prune_event_log` so it survives checkpoint advancement and event-log pruning. **Never reclaimed by time or session retention**: `client_slot` is persisted in the client's local `redb` across sessions and offline periods, so an expired session says nothing about unresolved publications. A field is removed only by (a) the owner's explicit `sfs_release_client_ack` after it has confirmed its final `slot_seq` and holds no unknown-outcome batch, or (b) operator `sfs_retire_client_slot`; both simply `HDEL` the field (no tombstone). **Absence means "unknown or retired slot", never `prev_seq = 0`:** `sfs_reserve_counter` creates `client:ack[<new_slot>] = "0:0:0:0"` atomically with `HINCRBY next_client_slot`, and publication rejects any slot without a field, so a released or retired slot can never restart at sequence 1. Memory is therefore bounded by slots that are live or awaiting operator retirement (~40 B each); retired and released slots cost 0 B. Status/doctor reports slots without a session for longer than `86,400 s` as candidates for retirement. |
| `P:{v:<id>}:receipts` | `HASH` | `trash_publication_receipts` | `<32B raw retained_publication_digest> -> "<first_bv>:<last_bv>:<count>"` | Checked before any write. Duplicate returns full `(first_bv, last_bv, count)` with `deduplicated = true` and zero writes. |
| `P:{v:<id>}:receipts:ver` | `ZSET` | — | Score: `last_bv`; Member: `<32B raw digest>` | Pruning is deferred (not implemented, lifecycle phase 7): PostgreSQL never deletes publication receipts in production. |
| `P:{v:<id>}:trash:auth` | `HASH` | `trash_entry_authority` | `<receipt_id_dec> -> <opaque binary RetainedEntry record>` (`receipt_id > 1`) | Single-winner CAS: `Retained (rev 0) -> Restored \| PurgeRequested (rev 1)`. Receipt removal refused (`RETAINED_RECEIPT_REMOVAL`). Finalized-orphan pruning is deferred (not implemented, lifecycle phase 7): PostgreSQL never deletes `trash_entry_authority`, and an age-only rule could drop authority that a client's unsettled purge still needs. |
| `P:{v:<id>}:acl` | `HASH` | `acl_rules` | `<ino_dec>:<principal_utf8> -> "<access_level_u8>:<updated_at_ms>"` | Co-committed atomically on `SetAclRule`/`RemoveAclRule` for event publication & Dump v6 parity. Foreground reads use local `redb`. |

#### F. Multi-format chunked serving checkpoints (`serving_checkpoint_encodings`)

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:chk:lease` | `HASH` | `bootstrap_checkpoint_leases` | `owner`, `fencing_token` (monotonic u64), `expires_at_ms` (server `TIME` lease-expiry field, no key `EXPIRE`) | Single-flight checkpoint publisher exclusion. A live renewal by the same owner keeps the token; a takeover after expiry, or the same owner after expiry, increments it. Release expires the lease only when `(owner, fencing_token)` match and is otherwise a no-op. |
| `P:{v:<id>}:chk:index` | `HASH` | `metadata_state` baseline slot + `serving_checkpoint_encodings` | `<fmt>:<schema> -> JSON {"gen", "format", "schema", "version", "chunks", "len", "sha256", "total_event_bytes", "published_at_ms", "publication_generation"}` (numbers as decimal strings) | One published generation per encoding, replaced only by a strictly newer version. At most 16 encodings (`CHECKPOINT_ENCODING_LIMIT`, enforced by `sfs_begin_checkpoint` before any upload and re-checked by `sfs_commit_checkpoint`), so every manifest scan in selection, reaping, and begin is bounded. Baseline `4:1` is the prune anchor and is mirrored into `meta.checkpoint_*`. |
| `P:{v:<id>}:chk:active` | `HASH` | — | `<gen> -> "<fmt>:<schema>:<chunk_count>"` (a two-field pre-release marker is retired as if it held 65,536 chunks) | Written first by a commit, so a generation is protected before it becomes visible. `sfs_reap_checkpoint` refuses any generation present here or referenced by `chk:index`. `sfs_begin_checkpoint` retires entries that `chk:index` no longer references. |
| `P:{v:<id>}:chk:staging` | `HASH` | — | `<gen> -> JSON {"owner", "token", "format", "schema", "version", "total_event_bytes", "len", "chunks", "sha256", "started_at_ms"}` | At most one in-flight upload: `sfs_begin_checkpoint` retires every earlier staging entry (an orphan of a crashed or abandoned publisher) to `chk:reap` in the same script. |
| `P:{v:<id>}:chk:parts` | `HASH` | — | `<gen> -> "<distinct_chunks_received>"` | Incremented by `sfs_put_checkpoint_chunk` only when the chunk key did not exist, so retries are idempotent; `sfs_commit_checkpoint` requires it to equal `chunks` without reading undeclared `chk:blob:*` keys. |
| `P:{v:<id>}:chk:readers` | `ZSET` | — | Score: `expires_at_ms` (server `TIME`); Member: `"<gen>:<reader_uuid>"` | Reader pin (15 min) taken atomically with checkpoint selection; prevents `sfs_reap_checkpoint` from unlinking a generation mid-download. Expired pins are purged on the next pin. |
| `P:{v:<id>}:chk:reap` | `HASH` | — | `<gen> -> "<chunk_count>:<next_idx>"` | Durable reclamation queue, populated atomically when a commit supersedes a generation or a begin retires an orphan, so a crash before `UNLINK` never leaks chunks. |
| `P:{v:<id>}:chk:blob:<gen>:<idx>` | `STRING` | `metadata_state.snapshot` / `serving_checkpoint_encodings.snapshot` | Raw binary chunk (`0 <= idx < chunk_count`, exactly 1 MiB except the last) | Immutable once written; uploads keep `<= 8` chunks in flight (`R8.4`). At most 65,536 chunks (64 GiB) per generation. |

#### G. Snapshot v2 catalog, O(batch) reachability, leases, and policies

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:snap:cat` | `HASH` | `snapshot_catalog` | `<snapshot_id> -> JSON SnapshotCatalogEntry` | Lifecycle ∈ `{creating, ready, failed, deleting, deleted}`. |
| `P:{v:<id>}:snap:cuts` | `ZSET` | — | Score: `cut_version`; Member: `<snapshot_id>` | All non-`deleted` snapshots; O(1) `min(cut_version)` and pin checks. Removed only by `sfs_snap_cleanup_finalize`, so a creating, ready, or deleting-with-mount snapshot keeps its pin. |
| `P:{v:<id>}:snap:src` | `HASH` | `snapshot_source_checkpoints` | `<snapshot_id> -> JSON SnapshotSourceDescriptor` | Checkpoint + event range for reconstruction. |
| `P:{v:<id>}:snap:src_floor` | `ZSET` | — | Score: `min_retained_version`; Member: `<snapshot_id>` | Atomically written with `snap:cuts` in `sfs_snap_capture_cut`; protects snapshot-retained events from pruning. |
| `P:{v:<id>}:snap:iref` | `HASH` | `snapshot_current_references` | `<ino_dec>:<object_id_dec> -> "1"` | Incremental per-reference presence map: `publish_event_batch` applies only `(added, removed)` deltas in **O(delta_objects_in_batch)** even for multi-GiB files. |
| `P:{v:<id>}:snap:refcnt` | `HASH` | — | `<object_id_dec> -> "<u32 refcount>"` | `0 -> 1` opens reachability interval; `1 -> 0` closes interval and enqueues GC candidate. |
| `P:{v:<id>}:snap:reach:open` | `HASH` | `snapshot_object_reachability` (`end_version IS NULL`) | `<object_id_dec> -> "<start_version_dec>"` | Enforces unique open interval per `(vol, object_id)` in O(1). |
| `P:{v:<id>}:snap:reach:hist` | `HASH` | `snapshot_object_reachability` (closed) | `<object_id_dec> -> <packed little-endian (start_u64, end_u64)[] pairs>` | Janitor inspects `K` candidates via two `HMGET` calls (`snap:reach:open` + `snap:reach:hist`) in **O(K)** without volume scans. Compacted when objects are deleted and unpinned by any active snapshot cut. |
| `P:{v:<id>}:snap:reach:batches` | `ZSET` | `snapshot_reachability_batches` | Score: `batch_version` (u64); Member: `"<batch_version_dec>"` | Per-batch idempotency guard; pruned in bounded O(log N + 64) steps alongside `event_log_prune_floor`. |
| `P:{v:<id>}:snap:reach:init` | `HASH` | `snapshot_reachability_bootstrap` | `initialized_version`, `initialized_at_ms`, `state` | Reachability initialization marker. |
| `P:{v:<id>}:snap:jobs` / `snap:jobs:q` | `HASH` / `ZSET` | `snapshot_creation_jobs` | Job state + server-`TIME` lease / score `next_run_ms` | O(log N) next-claimable job selection. |
| `P:{v:<id>}:snap:cleanup` / `snap:cleanup:q` | `HASH` / `ZSET` | `snapshot_cleanup_leases` | Maintenance-fenced cleanup lease (`owner`, `fencing_token`, `expires_at_ms`, `snapshot_id`, `epoch`: the publication epoch observed at claim) / score: the instant the snapshot becomes claimable (delete request time, or retention expiry of a `ready` row) | Claim skips, and finalize refuses, while a live `snap:mounts` lease or a live creation lease names the snapshot. A stale epoch refuses renew and finalize. |
| `P:{v:<id>}:snap:cleanup:lease_exp` | `ZSET` | `snapshot_cleanup_leases` (`lease_expires_at`, live rows) | Score: cleanup `lease_expires_at_ms`; Member: `<snapshot_id>` | Maintenance-probe index. Read only as `ZRANGEBYSCORE (now +inf LIMIT 0 1` (O(log N)); never scanned. **Lifecycle writers MUST maintain it atomically in the same script as `snap:cleanup`**: set the member to the lease expiry on every claim and renewal, and `ZREM` it on release and finalize. A member is live only while its score is greater than server `now`. An expired member may remain until the next claim replaces it, or a release or finalize removes it; the probe ignores it (§4.7.5). |
| `P:{v:<id>}:snap:mounts` / `snap:mounts:exp` | `HASH` / `ZSET` | `snapshot_mount_leases` | Mount record per `lease_id` (JSON: `snapshot_id`, `owner`, `cache_uuid`, `cache_sha256`, `token`, `expires_ms`); `seq` holds the last issued id / score `expires_ms` | Server-`TIME` lease; admits only `ready` unexpired snapshots. The fencing token is the `lease_id`. At most 256 live mounts (`SNAP_MOUNT_LIMIT`). |
| `P:{v:<id>}:snap:art` / `snap:art:att` | `HASH` / `HASH` | `snapshot_artifacts` / `snapshot_artifact_attempts` | Published artifact descriptor / in-flight attempt records | Tracked per `snapshot_id`. |
| `P:{v:<id>}:snap:proofs:<snap_id>` | `HASH` | `snapshot_artifact_payload_proofs` | `<object_id_dec>:<byte_offset_dec> -> JSON SnapshotPayloadProof` | Written via fenced `FCALL sfs_put_snapshot_proofs` (checking `meta.state == "active"`, `snap:cat`, and live `snap:jobs` lease); reclaimed via `UNLINK` on snapshot delete or volume destroy. |
| `P:{v:<id>}:snap:policy` / `snap:policy:slots` | `HASH` / `HASH` | `snapshot_policies` / `snapshot_policy_slots` | Policy hash (`enabled`, `generation`, `daily_at`, `timezone`, `retention_secs`, `activation_generation`, `activation_ms`, `latest_completed_ms`, plus the evaluator lease fields) / slot `<generation>:<local_date>:<daily_at>` -> JSON (`due` with `snapshot_id`, or `skipped`) | Generation CAS on set and cancel. A slot is written once, and a repeat follows it. Slot decisions come from the shared Rust policy module. The evaluator lease is `fenced_lease_*` on the policy hash, on server `TIME`. |

##### Snapshot policy confirmation

The 0.3.1 client sends [the activation checks](../../crates/studiofs-meta/src/redis_engine/lua/snapshot_activation.lua)
and the relevant v1 validators in one `EVAL` for set (two keys) or evaluation
(eleven keys). Both use the same connection for the subsequent `WAITAOF 1 0`
durability check. This preserves the installed v1 checksum required by older
clients. Evaluator leases, cancellation and policy loading still use `FCALL`.

A successful set records the new generation in `activation_generation` and
server time in `activation_ms`. A legacy set advances `generation` without
updating these fields. Ignore both fields unless the policy is enabled and
the generations match. The client reads this state with `HMGET` and the
script checks it again before recording a slot. It rejects due times at or
before confirmation or the last completed slot. These checks complement the
existing policy generation and live evaluator lease checks.

#### H. Payload GC, upload ledger, Janitor lock, and file locks

| Key | Type | PG Equivalent | Fields / Value Encoding | Invariants & Notes |
| --- | --- | --- | --- | --- |
| `P:{v:<id>}:gc:lock` | `HASH` | `pg_janitor_lock_key` | `owner` (1–128 bytes), `fencing_token` (decimal, monotonic, below 2^53), `expires_at_ms` (server `TIME` lease-expiry field, no key `EXPIRE`) | `SharedJanitorLockPort` on the generic fenced single-flight lease: absent → token 1; expired → token + 1 (busy at the maximum); same live owner → extend, keep token. Renew and release need a live `(owner, fencing_token)` match; release writes an expired tombstone that keeps the token; TTL ≤ 24 h, supplied by the caller (policy defaults 60 s / renew 15 s live in `coordination/leases.rs`). A malformed record refuses and never resets the token. Read-only `sfs_janitor_lock_validate` and `sfs_janitor_lock_read` (for ambiguous-outcome reconciliation) never write. |
| `P:{v:<id>}:gc:uploads` | `HASH` | `snapshot_payload_upload_objects` | `<object_id_dec> -> JSON {"state", "reconcile_owner", "lease_expires_at_ms", "reconcile_fence", "updated_at_ms"}` | `delete_pending`/`deleted` are terminal; `sfs_publish_event_batch` rejects references with `PAYLOAD_PUBLICATION_FENCED`. |
| `P:{v:<id>}:gc:uploads:lease_exp` | `ZSET` | `snapshot_payload_upload_objects` (`reconcile_lease_expires_at`, live `delete_pending` rows) | Score: reconcile `lease_expires_at_ms`; Member: `<object_id_dec>` | Maintenance-probe index. Holds only `delete_pending` objects that have a reconcile owner. **Lifecycle writers MUST maintain it atomically in the same script as `gc:uploads`**: add or refresh the member when a reconcile lease is claimed or renewed, and `ZREM` it when the owner is cleared, the object settles to `deleted`, or the lease is released. Probed with `ZRANGEBYSCORE (now +inf LIMIT 0 1`, never scanned. |
| `P:{v:<id>}:gc:uploads:open` | `ZSET` | `snapshot_payload_upload_objects` (rows in `uploading` or `retry_wait`) | Score: `0`; Member: 20-digit zero-padded `<object_id_dec>` (lexicographic order) | lifecycle phase 3 reconcile index. `sfs_frag_reconcile_claim` pages it with `ZRANGEBYLEX` (at most 256 fragments per call) instead of scanning `gc:uploads`. `sfs_frag_upload_begin` adds the member; the settlement scripts remove it when the object leaves `uploading`/`retry_wait`, and the claim script removes stale members lazily. Retry deadlines (`next_retry_at_ms`) gate claims in every state, as in PostgreSQL. |
| `P:{v:<id>}:gc:cand` | `ZSET` | `snapshot_payload_gc_candidates` | Score: `eligible_at_ms`; Member: `<object_id_dec>` | O(log N + K) paged GC candidates (`MAX_JANITOR_ELIGIBILITY_BATCH = 1000`). |
| `P:{v:<id>}:gc:fences` | `ZSET` | — | Score: `deleted_at_ms`; Member: `<object_id_dec>` | Terminal deletion fences eligible for bounded pruning (`JANITOR_DELETION_FENCE_PRUNE_BATCH_ROWS = 1024`). |
| `P:{v:<id>}:gc:sweep` | `HASH` | `snapshot_payload_sweep_checkpoints` | `<scope_name> -> JSON JanitorSweepCheckpoint` | Resumable Janitor sweep cursor. |
| `P:{v:<id>}:gc:reconcile_cur` | `HASH` | `snapshot_payload_reconcile_cursors` | `<cursor_name> -> JSON cursor` | Resumable upload-reconciliation cursor. |
| `P:{v:<id>}:gc:frags` | `HASH` | `snapshot_payload_upload_fragments` | `<object_id_dec>:<frag_id> -> JSON UploadedFragmentEntry` | Uploaded fragment reconciliation ledger. |
| `P:{v:<id>}:locks` | `HASH` | `file_lock_leases` | `<ino_dec> -> JSON {"kind", "exclusive_owner", "shared_owners", "generation", "expires_at_ms"}`; numbers are decimal strings, `shared_owners` is always an array | `SharedFileLockPort`; monotonic `generation`; server-`TIME` expiry. A last holder's release keeps a tombstone (no owners, `expires_at_ms` = release time, `generation` advanced) so the generation survives; pruning removes it. |
| `P:{v:<id>}:locks:exp` | `ZSET` | — | Score: `expires_at_ms`; Member: `<ino_dec>` | Index of every `locks` record. Bounded cleanup of expired records (`<= 128` per call). |
| `P:{v:<id>}:locks:floor` | `STRING` | — | Decimal `u64` | Largest generation of any pruned file-lock record in the volume. Acquire on a missing or pruned row starts at `max(row.generation, floor) + 1`, so generations never repeat after pruning. Only raised, never lowered. |

#### I. Ephemeral Pub/Sub channels (never durable source of truth)

| Channel | Payload | Producer / Consumer contract |
| --- | --- | --- |
| `P:{v:<id>}:ch:meta` | Compact hint `{"v": <version>}`, the last version of the write that was confirmed durable (never a head read afterwards, which may include an unconfirmed peer batch) | Published by the **client** (`PUBLISH` via `redis_engine::notifications::publish_hint`) only after `WAITAOF 1 0` confirms the write is durable: event-batch publication (including its dedup AOF barrier and reconciled commits), settings CAS, and S3 settings updates that append a settings event. Scripts never publish. A failed or unconfirmed write publishes nothing; a failed `PUBLISH` does not fail the committed write (`notify_failed`). |
| `P:{v:<id>}:ch:lock` | Compact hint `{"i": <ino>, "g": <generation>}` (`g` omitted after a full release: the reply carries no live lease, although the expired tombstone with the advanced generation stays in `locks` until pruning) | Published by the **client** after `WAITAOF` confirms a grant (`Acquired`), a renewal (`Renewed`), or a release (`Released`). `g` is the new generation and is included only when the reply carries a live lease; a full release publishes `{"i": <ino>}` only, and the tombstone generation stays in Redis. Blocked, not-held, lost (fenced), and refused outcomes publish nothing; expired-lock pruning publishes nothing. A failed `PUBLISH` is not reported (the poll fallback covers it). |

---

## 4. Atomic Transaction Protocol (`studiofs_meta_v1` Lua Library)

### 4.1 Core execution invariants

1. **Library persistence & no silent replacement:** All server-side mutations
   live in Redis Function library `studiofs_meta_v1` (persisted in AOF/RDB;
   `R1.7d`). Mount/connect validates `redis_lua_library` in `P:{global}:layout`
   against `FUNCTION LIST LIBRARYNAME studiofs_meta_v1` and fails closed on
   mismatch. Only `init`/`load`/`mupdate` load the library, and only with a
   non-replacing `FUNCTION LOAD`: Functions are instance-global while the
   install lock is per prefix, so an identical loaded revision (checked via
   `WITHCODE` checksum) is reused and a different revision fails closed with
   `RepairRequired`. A library revision change needs an isolated Redis
   instance (or an operator-coordinated `FUNCTION DELETE` across all prefixes).
2. **Declared keys only (`<= 20` fixed keys per script):** Every key read or
   written by a function MUST be passed in `KEYS`.
3. **Strict validate-before-write (Phase 1 / Phase 2):** Because Redis/Valkey
   Lua does not roll back partial writes on runtime error (`R1.4`):
   - **Phase 1 (Read & Validate):** Read server `TIME`, check
     `meta.state == "active"`, read and decode EVERY required field, check
     every fence, CAS precondition, nil-absence guard, and stream-top bound.
     Return a structured refusal immediately with **zero writes**.
   - **Phase 2 (Commit):** Execute ONLY infallible deterministic writes using
     values already validated in Phase 1, followed by non-fatal
     no `PUBLISH` (change hints are sent by the client after `WAITAOF`, §5.2).
     No error path or unchecked read is
     permitted after the first write.
4. **Same-connection `WAITAOF 1 0` durability gate:** Every durable mutating
   `FCALL` is pipelined on the **same TCP connection** with
   `WAITAOF 1 0 <timeout_ms>` and accepted ONLY when `numlocal >= 1`
   (`R4.10`).
   - **Duplicate-reply / post-reconnect `WAITAOF` rule:** Because a `duplicate`
     reply performs zero writes on this connection, the client MUST issue one
     small idempotent `FCALL` write on the same connection — updating
     `heartbeat_at_ms` on its live session via `sfs_renew_session`, or if its
     session is closed, `FCALL sfs_touch_aof_barrier` (which verifies
     `meta.state == "active"` before writing `meta:aof_barrier = "1"`) —
     followed by `WAITAOF 1 0 <timeout_ms>`. AOF execution order guarantees
     the earlier publication is on disk once the later write is fsynced —
     **provided the earlier batch was first confirmed committed via
     prune-proof server state** (`client:ack[<client_slot>]` showing
     `last_acked_slot_seq >= target_slot_seq` or `receipts` returning
     `duplicate`). On a new connection after disconnect, NEVER run
     `sfs_touch_aof_barrier` + `WAITAOF` without first confirming proof in
     `client:ack` / `receipts`, and NEVER auto-republish if proof is missing
     or ambiguous (republish only when `client:ack` proves
     `last_acked_slot_seq == target_slot_seq - 1`).
5. **Server clock only:** `now_ms = sec * 1000 + math.floor(usec / 1000)`
   from `redis.call('TIME')`.

### 4.2 `sfs_publish_event_batch` (publication fence + event publication)

**Declared `KEYS` (19 fixed keys, all `{v:<id>}`):**
1. `meta` · 2. `proto` · 3. `sess:data` · 4. `client:ack` · 5. `receipts` ·
6. `receipts:ver` · 7. `settings` · 8. `trash:auth` · 9. `acl` · 10. `events` ·
11. `events:idx` · 12. `snap:iref` · 13. `snap:refcnt` · 14. `snap:reach:open` ·
15. `snap:reach:hist` · 16. `snap:reach:batches` · 17. `gc:uploads` ·
18. `gc:cand` · 19. `watermarks`.

*(Note: server qualification `R1.5e` validated a 14-key publication script; event publication must
benchmark and verify this exact 19-key script.)*

**Phase 1 — Pre-write validation & reads (zero writes on any failure):**

1. **Volume existence, state & key-type sanity:** `meta` exists and
   `meta.state == "active"`. Verify key types for all Phase 2 target keys
   (`client:ack`, `acl`, `events:idx`, `receipts:ver`, `snap:reach:batches`,
   `gc:cand`) are absent or match their schema type so Phase 2 cannot hit
   `WRONGTYPE`.
2. **Format version (publication fence #1):** `tonumber(meta.metadata_format_version) == 7` (else `PublicationFenceReason::FormatMismatch { expected: 7, found }`).
3. **Write requirement (publication fence #2):** `tonumber(meta.write_requirement) <= caller_write_requirement` (else `PublicationFenceReason::WriteRequirementNewer { found, supported }`).
4. **Policy epoch (publication fence #3):** `tonumber(meta.publication_epoch) == caller_policy_epoch` (else `PublicationFenceReason::PolicyEpochStale { expected, found }`).
5. **Live session lease & fencing token (publication fence #4):** `sess:data[caller_session_id]` exists, `active == true`, `owner == caller_owner`, `policy_epoch == caller_policy_epoch`, `fencing_token == caller_fencing_token`, `lease_expires_at_ms > now_ms` (else `PublicationFenceReason::SessionFenceLost`).
6. **Prune-proof idempotency checks (`client:ack` + `receipts`):**
   - Read `client:ack[caller_client_slot]`:
     - If the field is absent (slot never reserved, released, or retired):
       reject with `CasConflict` (**0 writes**); the client enters
       slot-retired recovery (§6.1). A freshly reserved slot holds
       `"0:0:0:0"`, so `prev_seq = 0` comes only from that seed.
     - If `caller_slot_seq == prev_seq`: return immediately
       `{status = "duplicate", deduplicated = true, first_version = prev_first_bv, last_version = prev_last_bv, count = prev_count, notify_failed = false}`
       (**0 writes**, survives event-log pruning!).
     - If `caller_slot_seq < prev_seq` or `caller_slot_seq != prev_seq + 1`:
       reject with `CasConflict` (**0 writes**; prevents duplicate replay or
       out-of-order re-application of an already-committed batch).
   - If `retained_publication_digest` is non-empty and `HGET receipts <digest>`
     returns `"<first_bv>:<last_bv>:<count>"`, return the same `duplicate`
     reply (**0 writes**). *(Note: both checks run after fencing; a retry
     after session close or epoch change receives `SessionFenceLost` or
     `PolicyEpochStale` and must reacquire a session before retrying.)*
7. **Aligned per-call & per-batch size and stream-top guards:** Enforce the
   exact replay and Lua-execution ceiling at publish admission so neither a
   single batch nor a multi-batch call can bypass `read_event_page` or
   short-script bounds:
   - Total request payload across all batches `<= MAX_PUBLISH_BATCH_BYTES`
     (`4 MiB`, bounding Lua `ARGV` and `maxmemory` overshoot),
   - Total event count across the entire `sfs_publish_event_batch` call
     `<= MAX_EVENTS_PER_PUBLISHED_BATCH` (`4,096`, equal to
     `REPLAY_MAX_EVENTS_PER_PAGE`; bounds Lua execution work per call and is
     8× `EVENT_INSERT_CHUNK_SIZE` and 1,000× an unsplit child-purge group of
     3–4 events),
   - Every event `cid` length `<= 128` UTF-8 bytes, and
   - Total exact RESP wire bytes across the call (and therefore each batch)
     `<= REPLAY_MAX_BYTES_PER_PAGE` (`8 MiB`), where each batch's
     `batch_wire_bytes` sums the exact RESP-encoded size of its stream IDs,
     all 7 field names/values (`bv`, `bid`, `et`, `ep`, `cid`, `cts`, `len`),
     and array/bulk-string framing.
   Clients split oversized queues at safe batch boundaries (never splitting a
   3–4 event child-purge group); any request violating these bounds is
   rejected with zero writes as `SharedMetadataError::EventTooLarge { estimated, limit }`.
   Read stream top via `XREVRANGE events + - COUNT 1`:
   - If `tonumber(meta.version) > tonumber(meta.event_log_prune_floor)`, the
     stream MUST be non-empty and its top version prefix MUST equal
     `tonumber(meta.version)` **exactly** (failing closed on any gap below
     head as well as any stream entry beyond head).
   - If `tonumber(meta.version) == tonumber(meta.event_log_prune_floor)`
     (brand-new volume at `version = 0` or fully pruned to head), the stream
     must be empty or have top version prefix `<= tonumber(meta.version)`.
   This guarantees `XADD` with `<base_ver + 1>-1` cannot fail and cannot
   silently advance past a missing tail.
8. **Payload upload deletion fence (publication fence #6):** For every `object_id`
   referenced by `object_lifetime_changes` across the request's batches, read
   `gc:uploads[oid]`; reject `delete_pending` or `deleted` with
   `PublicationFenceReason::PayloadObjectFenced` (`PAYLOAD_PUBLICATION_FENCED`).
9. **Per-batch reachability & watermark pre-reads (preventing Phase 2 errors
   and preserving unique open intervals):**
   - Simulate `object_lifetime_changes` sequentially per batch `i = 0..batch_count-1`
     (in-memory Lua table overlay over `snap:iref`, `snap:refcnt`,
     `snap:reach:open`, `snap:reach:hist`):
     - For each `(ino, oid)` in batch `i`'s `added`: read `HEXISTS snap:iref <ino>:<oid>`
       (if already present in overlay, treat as idempotent no-op; if `refcnt`
       transitions `0 -> 1`, verify `HEXISTS snap:reach:open <oid> == 0` —
       reject with zero writes if an open interval already exists).
     - For each `(ino, oid)` in batch `i`'s `removed`: read `HEXISTS snap:iref <ino>:<oid>`
       (if absent in overlay, reject/no-op per contract; if `refcnt`
       transitions `1 -> 0`, verify `refcnt >= 1` and `snap:reach:open[oid]`
       is non-nil, caching `start_ver` and `snap:reach:hist[oid]`).
   - If `payload_upload_watermark` is present, read `watermarks[ns]` (default
     `0` if absent).
10. **Settings expiry revision & trash authority CAS (publication fence #7):**
    - For `PurgeRequested(Expired)`, verify `tonumber(settings.revision) == expected_settings_revision` (`PublicationFenceReason::RetainedAuthorityRejected` / `RETAINED_STALE_EXPIRY`).
    - Verify every `trash:auth` transition (`absent -> Retained(rev 0)` or
      `Retained(rev 0) -> Restored | PurgeRequested(rev 1)`) and refuse
      removal of any published receipt (`RETAINED_RECEIPT_REMOVAL`).
    - Unsplit child-purge groups (`SetXattr(RETAINED_RECEIPT_XATTR)` +
      child-purge events) arrive in one `publish_event_batch` request.

**Phase 2 — Atomic commit (infallible, uses only pre-validated locals):**

1. `last_bv = HINCRBY meta version batch_count`; `first_bv = last_bv - batch_count + 1`.
2. Append every event: `XADD events <bv>-<seq> bv <bv> bid <bid> et <et> ep <ep> cid <cid> cts <cts> len <len>`,
   record per-batch exact RESP wire size `HSET events:idx <bv> "<batch_event_count>:<batch_wire_bytes>"`,
   update prune-proof client ack `HSET client:ack <caller_client_slot> "<caller_slot_seq>:<first_bv>:<last_bv>:<batch_count>"`,
   and `HINCRBY meta total_event_payload_bytes <batch_payload_bytes>`.
3. If `retained_publication_digest` is present:
   `HSET receipts <digest> "<first_bv>:<last_bv>:<batch_count>"` and
   `ZADD receipts:ver <last_bv> <digest>`.
4. Apply validated `trash:auth` upserts and `acl` (`HSET`/`HDEL`) ops.
5. For each batch `bv = first_bv .. last_bv`, apply its pre-validated
   `object_lifetime_changes` (guarded by `ZADD snap:reach:batches NX <bv> <bv> == 1`;
   if `0`, skip idempotently):
   - Apply `HSET`/`HDEL` on `snap:iref` for that batch's net added/removed `(ino, oid)`.
   - Update `snap:refcnt`: `0 -> 1` writes `snap:reach:open[oid] = bv` and
     marks `gc:uploads[oid]` as `published`; `1 -> 0` deletes `snap:refcnt[oid]`
     and `snap:reach:open[oid]`, appends `(start_ver, bv)` to
     `snap:reach:hist[oid]`, and `ZADD gc:cand <eligible_at_ms> <oid>`.
   *(Applying per batch preserves `[3, 5)` intervals even when an object is
   added in batch 3 and deleted in batch 5 of the same multi-batch call.)*
6. If `payload_upload_watermark` is present and `new > old_wm`:
   `HSET watermarks <ns> <new>`.
7. Return `{status = "ok", deduplicated = false, first_version = first_bv, last_version = last_bv, notify_failed = false}`.
   The script does not publish. The client publishes `{"v": last_batch_version}` on
   `ch:meta` after its `WAITAOF` confirms this batch, and reports a failed
   `PUBLISH` as `notify_failed`; the reply slot is always `false` (§5.2).

### 4.3 `sfs_execute_feature_cutover`

**Declared `KEYS` (9):** `meta`, `proto`, `proto:hist`, `sess:data`, `sess:exp`,
`gc:lock`, `snap:cleanup:lease_exp`, `gc:uploads:lease_exp`, `snap:jobs:q`.
(`snap:cleanup` is not read: the cleanup check goes through its probe index.)

**Inputs:** `volume_uuid` (from the local format), `expected_policy_epoch`, `expected_head_version`,
`expected_checkpoint_version`, `check_maintenance` (`0`/`1`),
`check_snapshot_jobs` (`0`/`1`), the new `write_requirement` and
`requirements_json`, `actor_id`, and the `(session_id, fencing_token)` pairs
of every stored session the readiness read observed, closed and expired ones
included (at most 256, the `sfs_list_sessions` bound).

**Readiness (Rust).** The port reads the policy (an absent `proto` is the
Redis baseline at epoch 0), `meta` head and checkpoint, the `chk:index`
encodings, `sfs_maintenance_activity`, `ZCARD snap:jobs:q` and
`sfs_list_sessions`, and runs the backend-neutral
`evaluate_cutover_readiness`. Blockers refuse with `CutoverRefused` before
any script runs; an unchanged policy is a no-op that keeps its epoch. The
admin backend (`--dry-run` included) first refuses with `UuidMismatch` when
`meta.uuid` is not the local volume UUID, so a stale binding whose id now
names another volume never evaluates or changes that volume's policy.

**Phase 1:** Check `meta.uuid == volume_uuid` (else `VOLUME_UUID_MISMATCH`,
before any other guard), `meta.state == "active"` and
`meta.publication_epoch == expected_epoch` (else `CUTOVER_EPOCH_CONFLICT`,
mapped to `EpochConflict`), that `proto.policy_epoch` mirrors it, and that
`meta.version` and `meta.checkpoint_version` still equal the read. Readiness
judged every session (an expired or closed unsupported session blocks
Activate under `BlockUnknownWork`), so `sess:data` must hold exactly the
observed set: `HLEN` equals the observed count and every observed session is
present with the same fencing token (close and takeover bump it). Any drift
refuses with the retryable `CUTOVER_STATE_CHANGED`, so a retry re-evaluates
readiness; this replaces the PostgreSQL row locks. Before any of this the
script refuses, as malformed, a repeated observed session id and any
`requirements_json` not in the exact compact form `serde_json` emits for
`ProtocolRequirements`:
`{"read":[..],"write":[..],"maintain":[..],"checkpoint":{"format":N,"schema":N},"features":{..}}`,
with string arrays, `u16` integers in JSON integer syntax, and feature states
`available`, `compatible`, `required` or `retired`. The raw text is matched
because `cjson` loses the kind of an empty container and integer-vs-float;
container boundaries are found with a scan that skips string literals, so a
feature name containing brackets or escaped quotes, which PostgreSQL
accepts, is accepted here too.
`write_requirement` must be in `1..=32767`. Semantic
consistency stays with the Rust `advance_policy_epoch` that built the policy. With `check_maintenance` (Activate,
Contract, or changed maintain requirements) the script calls
`maintenance_activity` and refuses with `MAINTENANCE_IN_PROGRESS` on any
reason (`janitor_lease`, `snapshot_cleanup_lease`, `object_deletion_lease`;
§4.7). With `check_snapshot_jobs` (Activate, Contract) a non-empty
`snap:jobs:q` refuses the same way. The write requirement may fall: a
Deactivate that removes a write role lowers it, as on PostgreSQL.

**Phase 2:** Set `new_epoch = expected_epoch + 1`, write `proto`
(`policy_epoch`, `write_requirement`, `requirements_json`, `updated_by`,
`updated_at_ms`), `proto:hist[new_epoch]`, `meta.publication_epoch` and
`meta.write_requirement`, and return `{"ok", new_epoch}`. It does not
publish. Publication compares `meta.publication_epoch` exactly, so a writer
admitted under the old epoch cannot publish after the commit. A request whose
policy is already current is a no-op that reports success only after the UUID
check and a `sfs_touch_aof_barrier` write confirmed by `WAITAOF`: AOF order
then proves an earlier, unconfirmed cutover write durable. Without that
confirmation it fails as unconfirmed. This reconciles an ambiguous Expand,
Migrate or Activate retried without an expected epoch. Deactivate steps one
state per call and Contract refuses a retired feature, so after an ambiguous
reply the operator re-reads the epoch with `--dry-run` first; with the old
expected epoch any retry is an epoch conflict, as on PostgreSQL.

### 4.4 `sfs_prune_event_log`

**Inputs:** `caller_maintenance_epoch`, `max_batches` (`>= 1`, capped at `64`),
`caller_maintenance_capabilities`.

**Declared `KEYS` (7):** `meta`, `proto`, `events`, `events:idx`,
`snap:src_floor`, `snap:cuts`, `snap:reach:batches`.

**Phase 1 (Maintenance Fence):** Check `meta.state == "active"`,
`meta.publication_epoch == caller_maintenance_epoch`, and that the caller's
capabilities cover `proto.requirements.maintain`. No publication session and no
`gc:lock` are required: like the PostgreSQL port, the request carries only the
maintenance fence, and the single atomic script replaces PostgreSQL's advisory
prune exclusion. Compute
`safe_ceiling = min(published_baseline_checkpoint_version, min(snap:src_floor), min(snap:cuts))`,
where an unpublished baseline contributes `0`. If
`safe_ceiling <= meta.event_log_prune_floor`, return
`{"ok", 0, floor, safe_ceiling, total_rows, 0}` with zero writes (the port
maps this to `None`). Otherwise
`new_floor = min(safe_ceiling, cur_floor + min(max_batches, 64))`.

**Phase 2:** `pruned = XTRIM events MINID <new_floor + 1>-0`, delete pruned
version fields `HDEL events:idx <cur_floor + 1> ... <new_floor>` (`<= 64`
fields), remove `<= 64` `snap:reach:batches` entries at or below
`new_floor`, set `meta.event_log_prune_floor = new_floor` and
`meta.event_log_pruned_rows += pruned`, and return
`{"ok", pruned, new_floor, safe_ceiling, total_rows, 1}`. Because deletion and
the floor advance are one script, a replay reader that observes a missing
batch re-reads the floor and returns `RebootstrapRequired`, never a hole.

### 4.5 Chunked checkpoint protocol

Every function below is an `FCALL` pipelined with `WAITAOF 1 0`.

1. **Lease (`sfs_claim_checkpoint_lease`, 2 KEYS `meta`, `chk:lease`;
   `sfs_release_checkpoint_lease`, 1 KEY `chk:lease`):** server-`TIME` lease as
   described in §3.2 F. A live lease of another owner returns `{"busy"}` (the
   port maps it to `None`).
2. **Staging (`sfs_begin_checkpoint`, 8 KEYS `meta`, `sess:data`, `chk:lease`,
   `chk:index`, `chk:staging`, `chk:parts`, `chk:reap`, `chk:active`):** verifies the
   publication fence, the live checkpoint lease,
   `checkpoint_version <= meta.version`,
   `checkpoint_total_event_bytes <= meta.total_event_payload_bytes`, a strictly newer version than the
   published entry for `<fmt>:<schema>` (else `CHECKPOINT_SUPERSEDED`, mapped
   to `LeaseLost` as in PostgreSQL), and
   `chunks == ceil(len / 1 MiB) <= 65,536`. Allocates
   `gen = meta.checkpoint_gen_seq + 1` (a present but malformed sequence, an
   exhausted one reaching `2^53`, or a `gen` already in `chk:active`,
   `chk:staging`, or `chk:reap`, fails closed before any write),
   self-heals any state an interrupted commit left behind, and records the new
   staging document. Self-healing works on three kinds of entry. A staged
   generation that `chk:index` already references only has its staging records
   cleared. Any other staged generation is retired to `chk:reap`. A
   `chk:active` generation that `chk:index` no longer references is retired
   too, and so is every `chk:parts` field without a staging entry. The
   publisher then attempts a bounded, best-effort reclamation pass (`<= 8`
   steps × 64 chunks, about 512 MiB) before uploading. That frees memory held
   by smaller abandoned uploads, but a larger abandoned generation can stay
   queued after the pass, so it is not a capacity guarantee.
3. **Chunk upload (`sfs_put_checkpoint_chunk`, 4 KEYS `chk:lease`,
   `chk:staging`, `chk:parts`, `chk:blob:<gen>:<idx>`):** verifies the live
   lease, that the staging entry still exists for the same lease, the exact
   chunk key name, and the exact chunk length; then `SET`s the chunk and bumps
   `chk:parts[gen]`. Chunks are immutable: an identical retry is a no-op and
   different bytes for a stored chunk are refused (`CHECKPOINT_CHUNK_CONFLICT`).
   A chunk can never be written for a retired or committed generation.
4. **Atomic switch (`sfs_commit_checkpoint`, 9 KEYS `meta`, `sess:data`,
   `chk:lease`, `chk:index`, `chk:active`, `chk:staging`, `chk:parts`,
   `chk:reap`, `format_info`):** re-verifies the publication fence and lease,
   that every chunk was received, and the version rules. It then writes in a
   fixed order, so the state is safe wherever the script stops: `chk:active`
   first (protection), `chk:index` (visibility), the `4:1` prune anchor in
   `meta`, retirement of the superseded generation (queued in `chk:reap` before
   it is removed from `chk:active`, so it is never untracked), then
   `chk:parts`, and `chk:staging` last. `sfs_begin_checkpoint` retires orphans in the same
   queue-then-unprotect order. For `4:1` the `meta` update sets
   `meta.checkpoint_version`, `checkpoint_generation`
   (`publication_generation`), `checkpoint_publication_state = "published"`,
   `checkpoint_sha256`, `checkpoint_total_event_bytes`, and
   `checkpoint_published_at_ms`. Any commit failure (a lost reply, or a server
   error after writes Lua does not roll back) is classified atomically by the
   read-only `FCALL_RO sfs_checkpoint_commit_status` (6 KEYS `meta`,
   `chk:index`, `chk:active`, `chk:staging`, `chk:parts`, `format_info`). It
   returns one of three results. `committed` requires every commit write: the
   index references `gen`, `gen` is active, its staging records are gone, and
   for `4:1` the `meta` anchor matches. `absent` means the index does not
   reference `gen`. `partial` covers everything else. The client acknowledges
   `committed` only after a newer write confirmed by `WAITAOF 1 0`
   (`sfs_renew_session`, else `sfs_touch_aof_barrier`) proves it is on disk.
   It reports `partial` as `RepairRequired` and never as success, and returns
   the original error for `absent`.
5. **Selection and reader pin (`sfs_pin_checkpoint`, 4 KEYS `meta`,
   `chk:index`, `chk:readers`, `format_info`):** in one script, observes head,
   prune floor, and the index; selects the newest alternate encoding whose
   format and schema are in the caller's range, whose version is in
   `[prune_floor, head]` and not older than the published baseline, and which
   is not excluded, ranking by `(version, format, schema)`; validates and
   assembles the whole reply before the pin is written; falls back to the
   published baseline; returns `NEED_COMPATIBLE_CHECKPOINT <floor>` when no
   published checkpoint covers the floor. More than eight exclusions select the
   baseline only. Pins `<gen>:<reader>` and returns the descriptor with the
   `FormatInfo` bytes. The client then `GET`s each chunk (one 1 MiB reply at a
   time), unpins with `sfs_unpin_checkpoint` (1 KEY `chk:readers`), and re-pins
   at most three times if a chunk is unexpectedly missing. Digest and payload
   validation stay in `BootstrapCheckpointDescriptor::validate_and_decode`.
6. **Reclamation (`sfs_reap_checkpoint`, 4 + n KEYS `chk:active`, `chk:reap`,
   `chk:readers`, `chk:index`, `chk:blob:<gen>:<start..start+n-1>`, `1 <= n <= 64`):**
   returns `{"referenced"}` without writing for any generation in `chk:active` or
   referenced by `chk:index`, returns `{"pinned"}` while any live pin names
   the generation, verifies the exact key names and the resume cursor, then
   `UNLINK`s the chunks and advances or removes the `chk:reap` entry. A pass
   reads at most 64 queue entries (`HRANDFIELD` + `HMGET`), never the whole
   queue, and reports whether work remains from `HLEN chk:reap` after the pass. The publisher runs a bounded pass (`<= 8` steps) after staging and
   after every successful commit; `RedisEventLogAdapter::reap_retired_checkpoints` exposes
   the same bounded pass for maintenance.

### 4.6 Complete port-to-function mapping and fencing contracts

Every port method in `crates/studiofs-meta/src/shared_metadata/ports.rs`,
`snapshot_ports.rs`, and `janitor.rs` maps as follows:

| Trait & Method(s) | Execution / Lua function | Declared `KEYS` & Fencing Contract |
| --- | --- | --- |
| `SharedVolumeBootstrapPort::resolve_volume`, `read_volume_protocol`, `inspect_cutover_dry_run` | Read-only commands (`HGETALL`/`HMGET` on `meta`, `format_info`, `proto`, `sess:exp`) | Read-only; verifies `meta.state == "active"` and `P:{global}:layout`. |
| `SharedVolumeBootstrapPort::read_compatible_checkpoint` (currently `RedisEventLogAdapter::read_compatible_checkpoint`) | `sfs_pin_checkpoint`, chunk `GET`s, `sfs_unpin_checkpoint` (§4.5) | Selection, head, and prune floor observed in one script; the pinned generation cannot be reclaimed mid-download. |
| `SharedVolumeBootstrapPort::execute_feature_cutover` | `sfs_execute_feature_cutover` (§4.3) | 9 fixed keys (§4.3); `state == "active"`, `expected_epoch` CAS, unchanged head, checkpoint and live sessions, drained maintenance leases. |
| `SharedEventLogPort::validate_publication_session` | `sfs_validate_publication_session` (read-only Lua) | 3 keys (`meta`, `proto`, `sess:data`); runs publication fence checks #1–#5. |
| `SharedEventLogPort::publish_event_batch` | `sfs_publish_event_batch` (§4.2) | 19 fixed keys; full publication fence + prune-proof `client:ack` + `WAITAOF 1 0`. |
| `SharedEventLogPort::read_head_state`, `read_event_page` | `HGETALL meta` + `HMGET events:idx` page planner + bounded `XRANGE` (§5.1) | Read-only; bounds total RESP wire size (`<= 8 MiB`) and event count (`<= 4,096`) before payload read; returns `RebootstrapRequired` if `after < event_log_prune_floor`, or `ReplayGap` on missing version above floor. |
| `SharedCheckpointPort::claim_checkpoint_lease`, `release_checkpoint_lease`, `publish_checkpoint` | `sfs_claim_checkpoint_lease`, `sfs_release_checkpoint_lease`, `sfs_begin_checkpoint`, `sfs_put_checkpoint_chunk`, `sfs_commit_checkpoint`, `sfs_reap_checkpoint` (§4.5) | `state == "active"`, server `TIME` lease; takeover increments `fencing_token`; release checks `(owner, fencing_token)`; begin and commit re-verify the publication fence. |
| `SharedCheckpointPort::prune_event_log` | `sfs_prune_event_log` (§4.4) | 7 keys; maintenance fence + `min(published baseline, src_floor, cuts)` + `HDEL events:idx`. |
| `SharedSessionPort::register_session`, `renew_session`, `close_session`, `list_sessions`, `prune_expired_sessions` (+ `client:ack` release/retire) | `sfs_register_session`, `sfs_renew_session` (`require_live = false`), `sfs_close_session`, `sfs_list_sessions` (read-only), `sfs_prune_expired_sessions`, `sfs_release_client_ack`, `sfs_retire_client_slot` | `renew`: 4 keys (`meta`, `sess:data`, `sess:exp`, `client:ack`); `register`/`close`/`prune`: 3 keys (`meta`, `sess:data`, `sess:exp`); `list`: 2 keys (`meta`, `sess:data`). `state == "active"` on every call. `renew` fails closed when the record is closed, or when `(owner, fencing_token)` mismatches (checked whether or not the lease is live). An expired lease reacquires with `fencing_token + 1`, as the port contract requires. `close` increments the token and marks the record inactive; a foreign or absent session is a no-op. `list` returns every record (at most 256, else `SESSION_LIMIT`) with `active = record.active && lease_expires_at_ms > server now`; the Rust side never reads a local clock. `prune_expired_sessions` deletes, in one script, up to `min(max_sessions, 128)` records whose lease expired before `now - retention`, where `retention` is caller-supplied; it never names `client:ack`; `sfs_release_client_ack` (publication fence #4 live-session fence for the caller's own slot, plus caller-supplied `final_slot_seq == last_acked_slot_seq`) `HDEL`s one field, after which the client discards its persisted slot and reserves a fresh one; `sfs_retire_client_slot` (maintenance fence, explicit operator action) `HDEL`s the field; absence is itself the fail-closed marker. |
| `SharedFileLockPort::read_file_lock`, `acquire_file_lock`, `renew_file_lock`, `release_file_lock` (+ expired lock pruner) | `FCALL_RO sfs_read_file_lock`, `sfs_acquire_file_lock` (`WAITAOF`), `sfs_renew_file_lock` (`WAITAOF`), `sfs_release_file_lock`, `sfs_prune_expired_locks` | Read: 2 keys (`meta`, `locks`). Acquire and prune: 4 keys (`meta`, `locks`, `locks:exp`, `locks:floor`). Renew and release: 3 keys (`meta`, `locks`, `locks:exp`). `state == "active"`; server `TIME` expiry and `ttl <= 24 h`; `renew` requires `(owner, expected_generation)` and is fenced by `is_file_lock_owner_fenced`; `release` by a non-holder returns `not_held` with zero writes; ambiguous acquire/renew/release outcomes are never resent. Acquire and renew are never reconciled; a release is reconciled by `sfs_read_file_lock`. Scripts take no channel and never publish; after `WAITAOF` confirms a grant, renewal, or release, the client publishes the `ch:lock` hint (notifications, §5.2). |
| `SharedChangeNotificationPort::subscribe`, `SharedChangeSubscription::next_notification` | Dedicated connection `SUBSCRIBE ch:meta` / `ch:lock` (§5.2) with keepalive `PING` | Ephemeral only; requires an adapter built with `RedisEventLogAdapter::from_pool`. A closed or half-open connection surfaces as an error; the backend-neutral notification loop then reconnects with backoff and runs its mandatory post-subscribe safety refresh. Malformed payloads still wake the caller (`observed_version: None` / `ino: None`). |
| `SharedAllocatorPort::reserve_client_slot`, `reserve_allocator_namespaces`, `advance_payload_upload_watermark` | `sfs_reserve_counter`, `sfs_advance_watermark` | 2 keys (`meta`, `counters` or `watermarks`), 3 for `reserve_client_slot` (+ `client:ack`, seeded with `"0:0:0:0"` in the same script); `state == "active"`; atomic `HINCRBY` / monotonic `max(old, new)`. |
| `SharedVolumeSettingsPort::read_volume_settings`, `compare_and_set_volume_settings`, `update_shared_s3_settings` | `HGETALL settings`, `sfs_cas_volume_settings`, `sfs_update_s3_settings` | `cas`: 6 keys (`meta`, `proto`, `sess:data`, `settings`, `events`, `events:idx`), publication fence + `expected_revision` CAS + `SetVolumeSettings` event. `s3`: checks `expected_uuid`, updates `format_info` (plus settings CAS if `trash_days` set). |
| `SharedRetainedAuthorityPort::list_retained_authority`, `read_retained_authority_receipts` | `HGETALL trash:auth`, `HMGET trash:auth <receipts...>`, `sfs_seed_trash_authority` (load) (implemented in `redis_engine/retained.rs`, lifecycle phase 2) | Read-only for queries. The seed requires `meta.state == "active"`, admits each record or accepts an identical one, and refuses any conflicting record with zero writes; the Rust side sends at most 4,096 records per call. The receipt and trash-orphan pruners (`sfs_prune_receipts`, `sfs_prune_trash_orphans`) are deferred (not implemented, lifecycle phase 7): PostgreSQL never deletes these rows in production, and an age-only orphan rule can drop authority a client's unsettled purge still needs. The lifecycle sweep (`run_retained_lifecycle_once`) reads `trash:auth` and mutates local `redb` only, as on PostgreSQL; it issues no shared write. |
| `SharedJanitorLockPort::try_acquire_janitor_lock`, `renew_janitor_lock`, `release_janitor_lock`; inherent `RedisEventLogAdapter::validate_janitor_lock` | `sfs_janitor_lock_acquire`, `sfs_janitor_lock_renew`, `sfs_janitor_lock_release`, `sfs_janitor_lock_validate` (read-only), `sfs_janitor_lock_read` (read-only, reconciliation) | 2 keys (`meta`, `gc:lock`); `state == "active"`; server `TIME`; takeover increments `fencing_token`; renew/release require `(owner, fencing_token)`. Acquire and renew return a token only after `ensure_aof_barrier` (`WAITAOF`) confirms the write. An unknown outcome is resolved by `sfs_janitor_lock_read` and never re-sent: acquire → `Some` iff the same owner holds a live lease; renew → `Some` iff live with the same token and an expiry past the caller's lease; release → `false` iff the record no longer carries the caller's owner and token. Only unknown transport outcomes (`Unavailable`, `NotDurable`, `Cancelled`) are reconciled, as for file locks; a refusal, server error, or malformed reply is returned unchanged, so an old live lease can never mask a refused renewal (§4.7.4). |
| `maintenance_activity` probe (lease phase 4; read by the cutover): `RedisEventLogAdapter::maintenance_activity`, `require_no_maintenance` | `sfs_maintenance_activity` (read-only; `sfs_execute_feature_cutover` calls the same Lua helper inside its own script) | 4 keys (`meta`, `gc:lock`, `snap:cleanup:lease_exp`, `gc:uploads:lease_exp`); `state == "active"`. Returns the first live reason in order: `janitor_lease`, `snapshot_cleanup_lease`, `object_deletion_lease` (mirrors PostgreSQL `apply_locked_volume_protocol_update`). Each index is probed with one `ZRANGEBYSCORE (now +inf LIMIT 0 1`, O(log N); `snap:cleanup` and `gc:uploads` are never scanned. Any reason maps to `ProtocolRejection::MaintenanceInProgress`. |
| `JanitorRemoteBackend` (`try_acquire`/`release_global_janitor_lock`, `lock_is_held`, `verify_payload_gc_schema`, `validate_protection`, `retire_abandoned_uploads`, `check_eligibility`, `claim_object_deletions`, `settle_object_deletions`, `gc_candidate_page`, `prune_object_deletion_fences`, `load`/`save_sweep_checkpoint`) | Delegates lock to `sfs_janitor_lock_*`; `verify_payload_gc_schema` validates `P:{global}:layout`; `sfs_claim_object_deletions`, `sfs_settle_object_deletions`, `sfs_prune_deletion_fences`, `ZRANGEBYSCORE gc:cand`, `HMGET snap:reach:open`/`hist`, `HGET`/`HSET gc:sweep` Keys by function (all hash-tagged): `sfs_claim_object_deletions` 10 (`meta`, `proto`, `gc:lock`, `gc:uploads`, `gc:uploads:lease_exp`, `gc:cand`, `snap:refcnt`, `snap:cuts`, `snap:reach:open`, `snap:reach:hist`); `sfs_settle_object_deletions` 5 (`meta`, `gc:uploads`, `gc:uploads:lease_exp`, `gc:cand`, `gc:fences`); `sfs_prune_deletion_fences` 8 (`meta`, `proto`, `gc:lock`, `gc:uploads`, `gc:frags`, `gc:fences`, `watermarks`, `snap:reach:hist`; a pruned object's closed history is dropped with its record); `sfs_janitor_protection` 7 and `sfs_gc_candidate_page` 2 (read-only); `sfs_retire_abandoned_uploads` 10; `sfs_save_sweep_checkpoint` 4 (`meta`, `proto`, `gc:lock`, `gc:sweep`). Claim, prune, retire (non-dry-run), and sweep-save enforce the maintenance fence and the Janitor lock fence (`gc:lock`, `fenced_lease_require_live`); a dry-run retirement skips the maintenance fence, as PostgreSQL does. Settlement requires the held Janitor lock (checked client-side by `live_lease()` before the script runs, as PostgreSQL `settle_object_deletions` requires) for every settlement call; claimed `Finished` and `Released` settlements additionally need the claim's owner and fencing token, while `Deferred` carries only the object id and just reschedules its candidate; `sfs_settle_object_deletions` itself checks the claim owner and fence for `Finished`/`Released` only. Pin check: an object is pinned when `snap:refcnt` is present or when a `snap:cuts` score lies in its open interval (`snap:reach:open`) or a historical interval `[start, end)`; this is a superset of the PostgreSQL pin query, which also requires a live catalog lifecycle, because a cut stays in `snap:cuts` for as long as its snapshot is creating, ready, or deleting with a live mount (WU5/WU6 must keep that invariant). Claims are granted only for `published`, `deleted`, `delete_pending`, or untracked objects with no live lease, and an in-flight `uploading`/`uploaded`/`retry_wait` object is protected. A deferral sets `gc:cand` score to `now + 60000` ms (`ZADD XX`); `sfs_gc_candidate_page` returns at most `limit` members of `gc:cand` in `(score, member)` order after a `(score, oid)` cursor and never returns a score above `max_score_ms`. The cursor does not need its member to still exist: a binary search over the members tied at the cursor score (byte order) finds the first member after the cursor in O(log^2 N) single-member reads, and the page reads at most `limit` members; every read is bounded by the limit, so a page costs O(log² N + limit): two `ZCOUNT` calls (O(log N) each), O(log N) single-member `ZRANGE` rank lookups (O(log N) each) for the tie-range binary search, and one `ZRANGE` of at most `limit` members. Prune removes only fences below the namespace watermark whose record is terminal, at most 1,024 per script and 64 per call. |
| `UploadedFragmentLedger` (`begin`/`confirm_fragment_upload*`, `claim`/`finish_uploaded_fragment_reconciliation`, `claim`/`finish_uploaded_object_deletion`, `report_quiescent_payload_upload_watermark`) | `sfs_frag_upload_*`, `sfs_frag_reconcile_*`, `sfs_claim_uploaded_object_deletion`, `sfs_finish_uploaded_object_deletion`, `sfs_advance_watermark` | Keys: `meta`, `proto`, `gc:lock`, `gc:uploads`, `gc:uploads:open`, `gc:frags`, `gc:reconcile_cur`, `watermarks`; begin refuses a counter below its namespace watermark (`PAYLOAD_PUBLICATION_FENCED`); maintenance fence on deletion claims; `delete_pending` never revived. |
| `SnapshotJobStore`, `SnapshotCleanupStore`, `SnapshotMountStore`, `SnapshotPolicyStore` | `sfs_snap_capture_cut`, `sfs_put_snapshot_proofs`, `sfs_snap_job_*`, `sfs_snap_cleanup_*`, `sfs_snap_mount_*`, `sfs_snap_policy_*` | `sfs_snap_capture_cut` atomically reads `meta.version` and writes `snap:cat`, `snap:cuts`, `snap:src`, `snap:src_floor` in one script. `sfs_put_snapshot_proofs` checks `meta.state == "active"` + `snap:cat` + live `snap:jobs` lease. Cleanup claim, renew, release and finalize (`sfs_snap_cleanup_claim` 10 keys, `_renew` 4, `_release` 2, `_finalize` 16 including `snap:proofs:<id>`) enforce the fence, with the epoch recorded at claim, and refuse with `SNAP_MOUNTED` or `SNAP_CREATING` while a live mount or creation lease exists. Mounts: `sfs_snap_mount_acquire` 4 keys (`ready` only, else `SNAP_NOT_READY`), `_renew` 5, `_release` 2, `_active` 2 (read-only). Policies (v1 names, see [0.3.1 execution](#snapshot-policy-confirmation)): `sfs_snap_policy_set`, `_load` and `_cancel` take 2 keys (generation CAS, `SNAP_POLICY_STALE`); `_claim`, `_renew` and `_release` take 2 keys (evaluator lease, `SNAP_LEASE_BUSY`); `sfs_snap_policy_evaluate` takes 11 keys and refuses (`FENCED_LEASE_NOT_HELD`, `SNAP_POLICY_STALE`) before any write. Port mapping: `SNAP_NOT_HELD` and `FENCED_LEASE_NOT_HELD` map to `stale_lease` (`stale_evaluator_lease` for the evaluator); `SNAP_POLICY_STALE` maps to `stale_policy_generation`; `SNAP_LEASE_BUSY` maps to `stale_evaluator_lease`; `SNAP_MOUNTED`, `SNAP_CREATING`, `SNAP_MOUNT_LIMIT` and `MAINTENANCE_FENCED` are retryable. |
| `SnapshotArtifactStore`, `SnapshotSourceReader`, `SnapshotPayloadReader`, `SnapshotClock` | Object-store / local-clock traits (non-Redis); artifact attempt/final metadata recorded in `snap:art:att` / `snap:art` via `sfs_snap_job_*`. `SnapshotSourceReader` (WU5) reads `snap:src` and the pinned checkpoint through the existing checkpoint and replay readers. | S3 object storage + local `redb`/clock; Redis stores only catalog/artifact descriptors and proof hashes. Source reconstruction materialises into a local `redb` engine; no Redis write. |

### 4.7 Lease inventory, time model, and ambiguous outcomes

The policy source of truth is `shared_metadata/coordination/leases.rs`
(`LeaseKind`, `lease_policy_for`). This section records how each family is
realized on Redis, and states its durable or ephemeral choice.

**Durable by default.** Every lease record below is a hash or ZSET field
persisted under AOF. No lease key uses `EXPIRE` or `PEXPIRE`. Expiry is a
`*_at_ms` value compared with server `TIME`. A released or expired record stays
as a **tombstone** that keeps its `fencing_token` (or file-lock `generation`)
until a bounded pruner removes it, so the next grant always advances past it.
Every grant and renewal is an `FCALL` pipelined with `WAITAOF 1 0` (§4.1 #4).
The one ephemeral lease is the prefix install lock (row 11).

#### 4.7.1 Lease inventory

| Lease family | Redis key(s) | Exclusivity | Fencing value and how it advances | Durable or ephemeral | Status |
| --- | --- | --- | --- | --- | --- |
| 1. `client_sessions` | `sess:data` (HASH, one JSON record per session UUID); `sess:exp` (ZSET index, score `lease_expires_at_ms`) | Multi-holder: one record per session | `fencing_token` starts at 1; +1 on expiry-reacquire and on close; renew needs `(owner, token)` | **Durable.** Lease expiry is a JSON field; no key `EXPIRE`. Closed or lapsed records stay until `sfs_prune_expired_sessions` removes them (retention caller-supplied) | Implemented: lease phase 3 (`SharedSessionPort`) |
| 2. `file_lock_leases` | `locks` (HASH per inode); `locks:exp` (ZSET, score `expires_at_ms`); `locks:floor` (STRING) | Shared or exclusive per inode | `generation` advances on every acquire, renew, and release, and is never reused. Pruning raises `locks:floor` | **Durable.** A last holder's release leaves a tombstone (no owners, `expires_at_ms` = release time). Pruning removes expired rows, at most 128 per call | Implemented: lease phase 1 |
| 3. `bootstrap_checkpoint_leases` | `chk:lease` (HASH: `owner`, `fencing_token`, `expires_at_ms`) | Single-flight per volume | Same live owner keeps the token. A takeover, or the same owner after expiry, adds 1. Release sets `expires_at_ms` to now only when `(owner, token)` match | **Durable.** Release leaves an expired record, never deletes it | Implemented before lease management; unchanged by WU1–WU4 |
| 4. `snapshot_creation_leases` | `snap:jobs` (HASH, lease fields per job); `snap:jobs:q` (ZSET, claim order) | Single-flight per job | Same as the fenced primitive (`fenced_lease_*`): absent → 1, expired → +1, live same owner keeps it | **Durable**, no `EXPIRE`, tombstone on release | Primitive provided . Record layout and writers: lifecycle operations |
| 5. `snapshot_cleanup_leases` | `snap:cleanup` (HASH); `snap:cleanup:q` (ZSET); `snap:cleanup:lease_exp` (ZSET, probe index) | Single-flight per volume | As row 4 | **Durable.** The probe index holds a member while the lease is live; an expired member lingers until it is replaced or removed (§4.7.5) | Implemented: lifecycle phase 6 (claim, renew, release, finalize; epoch-fenced). Probe index provided (WU4) |
| 6. `snapshot_policy_evaluator_leases` | `snap:policy` (HASH: generation CAS, activation generation and cutoff, and evaluator lease fields); `snap:policy:slots` (HASH) | Single-flight per volume | As row 4 | **Durable**, no `EXPIRE` | Implemented: lifecycle phase 6 (`sfs_snap_policy_*`) |
| 7. `snapshot_mount_leases` | `snap:mounts` (HASH, one record per mount); `snap:mounts:exp` (ZSET, score `expires_at_ms`) | Multi-holder: one record per mount | Each mount record carries its own fencing token (the lifecycle layer fixes the field); renew and release need `(mount, token)` | **Durable**, no `EXPIRE` | Implemented: lifecycle phase 6 (`sfs_snap_mount_*`); cleanup checks live mounts in its own script. Mounts are not in the maintenance probe (§4.7.5) |
| 8. Per-object payload deletion claim | `gc:uploads` (HASH, JSON: `reconcile_owner`, `lease_expires_at_ms`, `reconcile_fence`); `gc:uploads:lease_exp` (ZSET, probe index, `delete_pending` objects with an owner only) | Single-flight per object | `reconcile_fence` increments on the transition to `delete_pending` (§4.6). The per-claim token belongs to the lifecycle layer, on `fenced_lease_*` | **Durable** (JSON fields); index member only while the claim is live | Probe index provided (WU4). Claim and settle scripts: lifecycle operations |
| 9. Global Janitor lease | `gc:lock` (HASH: `owner`, `fencing_token`, `expires_at_ms`) | Single-flight per volume | Absent → 1; expired → +1 (busy at 2^53 − 1); same live owner extends and keeps the token; renew and release need a live `(owner, token)` | **Durable**, no `EXPIRE`. Release leaves an expired tombstone with its token. TTL ≤ 24 h, caller-supplied | Implemented: lease phase 2 (`SharedJanitorLockPort`) |
| 10. Event-log prune | None | **No lease.** One atomic script, `sfs_prune_event_log` | Maintenance-epoch fence: `meta.publication_epoch` must equal the caller's epoch and the capability must cover `maintain`. No token | `meta.event_log_prune_floor` is written in the same script. No lease state | Implemented. Not a WU4 probe input |
| 11. Volume init and load serialization | Identity reservation: `vol:names`, `vol:uuids`, `vols`, `vol:init_owner`. Init token in `settings` and `format_info`. Prefix install lock: `layout:lock` | Identity: unique by name, UUID, and ID. Install lock: one installer per prefix | Init token: activate and release require the matching token. Install lock: compare-and-delete on a UUID value (no counter) | Identity reservation: **durable**, no expiry. Install lock: **ephemeral**, `SET NX PX 60000` (key expiry). This conflicts with §1.2; see the note below | Identity: event publication, implemented. Install lock: pre-existing in `redis_engine/bootstrap.rs` |
| 12. Cutover mutual exclusion | `meta` (`publication_epoch`), `proto`, `proto:hist`, plus the probe keys (§4.3) | **No lease.** Epoch CAS plus the `maintenance_activity` check in one script | `publication_epoch` CAS on `expected_epoch` | **Durable** hash fields | Probe implemented (WU4). `sfs_execute_feature_cutover`: maintenance |

*Note on row 11.* The install lock is a key-expiry lease with no fencing token.
§1.2 forbids key expiry as a correctness or fencing mechanism. The lock is held
only during one-shot `init`/`load`/`mupdate`, and `commit_layout` checks the lock
token, so a late installer cannot write. The conflict remains open and is not
changed by this section.

#### 4.7.2 Time model

1. **Server clock only.** Every expiry decision (grant, renew, release, prune,
   mount, reader pin, and reconciliation read) compares a stored `*_at_ms`
   value with `now_ms` from `redis.call('TIME')` in the same script. Clients send
   durations (`ttl_ms`) and never send timestamps for expiry decisions. A client
   may keep an `expires_at_ms` it received from the server, but it never
   compares that value with its own clock.
2. **Holder deadline.** A holder computes its local deadline as
   `T_start + ttl − margin` on the monotonic clock (`Instant`). `T_start` is read
   **before** the request is sent. The server's expiry is `server_now + ttl`,
   and `server_now` is not earlier than the send, so the local deadline is never
   later than the server expiry (clock-rate error is covered by the margin). The
   margin must be at least one renew interval. After the deadline the holder
   stops all writes under that lease and reacquires, or treats the lease as
   lost.
3. **Cadence in code.**

   | Family | TTL | Renew cadence | Source |
   | --- | --- | --- | --- |
   | File locks | caller-supplied, ≤ 24 h | 50% of TTL; retry after `min(TTL, 1 s) / 2` | `file_lock_renewal_interval`, `file_lock_retry_interval` (`shared_metadata/coordination/file_locks.rs`); `MAX_FILE_LOCK_TTL` |
   | Janitor | caller-supplied, ≤ 24 h; policy default 60 s | 15 s (policy default) | `DEFAULT_JANITOR_LOCK_TTL`, `DEFAULT_JANITOR_LOCK_RENEW_INTERVAL` (`leases.rs`). No production caller reads them yet |
   | Client sessions | 60 s | 15 s heartbeat; inactive retention 86,400 s | `LEASE_TTL`, `HEARTBEAT_INTERVAL`, `INACTIVE_SESSION_RETENTION` (`shared_metadata/replication/sessions.rs`) |
   | Checkpoint lease | caller-supplied, ≤ 24 h | caller-driven (policy default 300 s / 60 s) | `MAX_CHECKPOINT_LEASE_TTL`; `leases.rs` |
   | Snapshot creation, cleanup, and policy-evaluator leases | policy default 60 s | 15 s | `leases.rs`; applied by lifecycle operations |
   | Per-object deletion claim | policy default 300 s | unspecified (`default_renew_interval: None`) | `lease_policy_for(PayloadDeletionClaim)` in `leases.rs`; applied by lifecycle operations |
   | Chunk reader pin | 15 min | none (re-pin) | `READER_PIN_TTL` |

   *Implementation gap (not changed here).* `coordination/file_locks.rs` sets
   `next_renew_at` from `Instant::now()` taken **after** the port call returns
   (`record_acquire`, `record_renew`). It must use the instant before the send.
   Until this is fixed, a holder can believe it holds a lease longer than the
   server does.

#### 4.7.3 Fencing

1. **Refusal with no writes.** Every mutator of a leased record checks
   `(owner, token)` (file locks: `(owner, expected_generation)` through
   `is_file_lock_owner_fenced`) against the stored record in Phase 1, after
   reading `TIME`. A mismatch or an expired lease is refused: `FENCED_LEASE_NOT_HELD`
   (janitor renew), `not_held` (file-lock release), `ok 0` (janitor release),
   `SESSION_FENCE_LOST` (session renew, mapped to `LeaseLost`; session close
   maps it to `Ok(())`, an idempotent no-op, like the in-memory and PostgreSQL
   adapters), and `busy` (acquire against a live different owner).
2. **Stale owners cannot reach a successor's record.** A successor's grant
   advances the token or generation, so a stale `(owner, token)` no longer
   matches. Its renew and release are refused, and its release of a successor's
   lease returns no write.
3. **Tokens never reset.** A tombstone keeps its token. A file-lock grant after
   pruning starts at `max(generation, locks:floor) + 1`. Tokens stay below
   2^53, and an exhausted lease is refused as `busy`, never reissued.
4. **Lifecycle writers.** A script that mutates a snapshot, cleanup, policy, mount,
   or object-deletion record calls `fenced_lease_require_live(key, owner, token, now)`
   inside `studiofs_meta_v1` in Phase 1, with `now` from its own `TIME`, before
   the first write. `sfs_janitor_lock_validate` is advisory. A result read in one
   script does not guard a write in a later script.

#### 4.7.4 Ambiguous outcomes and reconciliation

1. **Unknown outcome.** The file-lock and Janitor ports share one transport
   classifier (`execute_lock_write`): only `Unavailable`, `NotDurable`
   (`WAITAOF` not confirmed), and `Cancelled` are unknown and may be
   reconciled. Every other failure is returned unchanged and never triggers a
   read, so a refused write cannot be masked by an older live lease. Not
   reconciled does not mean not applied: only `NotDispatched` and a script
   refusal prove that nothing was written. After a server error (a Lua
   runtime error does not roll back earlier writes) or a malformed reply
   (the script may have committed before decoding failed), the outcome is
   unknown and the caller must not assume the write did not apply. The session port
   checks its arguments (TTL of at least 1 ms) before any command and then
   reconciles any error that is not a definite refusal
   (`is_definite_no_write_error`).
2. **Read-only reconciliation, never a resend.** Each port reads the authoritative
   record once and decides from it:

   | Operation | Reconciled as applied when | Otherwise |
   | --- | --- | --- |
   | File-lock acquire | Never reconciled: a same-owner acquire or renewal also leaves the owner holding a newer lease with its own expiry, so a read cannot prove this grant or the expiry it set | Original error; the caller retries. A retry is a new same-owner grant with a new generation and expiry, not a replay, and is safe because the caller adopts the lease it returns |
   | File-lock renew | Never reconciled: this renewal, a same-owner acquire, and on a shared row any holder's acquire all advance `generation` and reset the expiry | Original error; the caller retries. Renewal accepts the owner's own newer generation, and the retry's reply carries the generation and expiry the caller adopts |
   | File-lock release | No record, or `owner` is no longer listed | Original error |
   | Janitor acquire | Same owner holds a live lease | `None` if another owner holds a live lease; otherwise the original error |
   | Janitor renew | Stored token matches, is live, and expires after the caller's lease | Original error if still ours but not extended; `None` if expired or superseded |
   | Janitor release | Never: a record still carrying the caller's token cannot tell this release's tombstone from a natural expiry, so it returns the original error | `false` when the record no longer carries the caller's owner and token |
   | Session register | The caller's record is live, with token 1 and the requested epoch | Original error |
   | Session renew | Record belongs to the caller, is live, has token or token + 1 and the requested epoch, and expires strictly after the held lease (an equal expiry is the held lease, not proof) | Original error (the old, still-live expiry stands) |
   | Session close | Record absent or inactive | Original error |

   If the read also fails, the original error is returned, and the holder
   treats the lease as unknown. It lapses at the deadline in §4.7.2.
3. **AOF barrier before a grant is reported.** Acquire and renew return a grant
   only after `WAITAOF 1 0` confirms it. File-lock grants rely on the pipelined
   `WAITAOF` (`execute_fcall_waitaof`, `numlocal >= 1`) and are never reconciled. Janitor grants run `ensure_aof_barrier` after the FCALL. Reconciled
   session grants and file-lock releases also run `ensure_aof_barrier`. A grant
   lost after a crash could let two holders coexist. A lost renewal only lapses at
   its TTL. A directly acknowledged release relies on the pipelined `WAITAOF`.

#### 4.7.5 Maintenance coordination

1. **Replay and read paths take no lease.** `read_event_page`, `read_head_state`,
   `sfs_list_sessions`, `sfs_read_file_lock`, `sfs_janitor_lock_read`,
   `sfs_janitor_lock_validate`, and `sfs_maintenance_activity` write nothing and
   wait on nothing. Chunk reader pins are bounded ZSET entries with a 15-minute
   score, not leases, so replay cannot deadlock with a maintenance holder.
   Janitor read and validate, and `sfs_maintenance_activity`, are sent as `FCALL`,
   not `FCALL_RO`. They are read-only by construction, not by Redis enforcement.
2. **Cutover uses `maintenance_activity` atomically.** `sfs_execute_feature_cutover`
   calls the `maintenance_activity` helper inside its own script
   whenever maintain requirements change. The check and the `proto` /
   `meta.publication_epoch` write are one atomic script. It refuses with
   `MAINTENANCE_IN_PROGRESS` for any reason. The probe checks `gc:lock` and the two
   ZSET indexes, each with one `ZRANGEBYSCORE (now +inf LIMIT 0 1`. The cost is
   O(log N). `snap:cleanup` and `gc:uploads` are never scanned.
3. **Index contract for Lifecycle writers (§3.2 G and H).** Every script that sets,
   renews, or clears a snapshot cleanup lease or a `delete_pending` reconcile lease
   updates `snap:cleanup:lease_exp` or `gc:uploads:lease_exp` in the same script as
   the record. A member means a lease that is live or not yet replaced. The probe reads only members scored above `now`, so it ignores expired members, but
   writers should remove a member on release.
4. **Mount leases are outside the probe.** `snap:mounts` does not block
   `sfs_maintenance_activity`. Snapshot cleanup must refuse while a live mount
   exists, and the lifecycle layer checks that in its own script.
5. **Index keys are declared.** `snap:cleanup:lease_exp` and `gc:uploads:lease_exp`
   are in the `studiofs_meta_v1` key registry and in the teardown list (§2.3).

---

## 5. Bounded Paged Replay and Ephemeral Notifications

### 5.1 Paged ordered replay (`read_event_page`)

Inputs: `after_version` (u64), `target_version` (optional u64, defaults to
current `meta.version`), `max_batches` (default `64`), `max_events` (default
`4,096`), `max_bytes` (default `8 MiB` total estimated RESP wire bytes).

To prevent an unbounded server reply both on large single events (e.g.,
`512 × 4 MiB = 2 GiB`) and on dense small events where per-event stream IDs,
field names, and RESP framing would otherwise dwarf raw payload bytes,
`read_event_page` **plans the exact wire-byte- and event-count-bounded
version range before reading any stream payload**:

1. Read `meta` (`version`, `event_log_prune_floor`, `checkpoint_version`).
   If `after_version < event_log_prune_floor`, return `RebootstrapRequired`.
   If `after_version >= effective_target`, return empty page
   (`has_more = false`).
2. **Pre-fetch exact batch wire sizes & event counts (`HMGET events:idx`):**
   Let `plan_end = min(effective_target, after_version + max_batches)` (at
   most 64 versions). Fetch their compact `<event_count>:<wire_bytes>`
   entries in one tiny `HMGET P:{v:<id>}:events:idx <after+1> ... <plan_end>`
   call (~1.5 KiB total), where `wire_bytes` is the exact RESP-encoded byte
   length of the batch's stream entries (including exact `len(ep)`,
   `len(cid)`, `len(bid)`, stream IDs, field names, and RESP framing).
   - Walk `v = after_version + 1 ..= plan_end` accumulating `wire_bytes` and
     `events`: stop **before** adding a batch that would push
     `wire_bytes > max_bytes` (`8 MiB`) **or** `events > max_events`
     (`4,096`). Because §4.2 #7 enforces the identical per-batch ceiling
     (`<= 4,096` events and `<= 8 MiB` wire bytes) at publish admission, the
     first batch (`after_version + 1`) is guaranteed to fit within both caps.
     If a corrupted or externally migrated batch ever exceeds `max_bytes` or
     `max_events` on its own, fail closed **before** issuing `XRANGE` with
     `SharedMetadataError::EventTooLarge { estimated, limit }`.
   - This yields an exact inclusive version range `[after_version + 1, page_end]`
     whose total wire response size (including framing) is strictly
     `<= max_bytes` (`8 MiB`) and total event count is strictly
     `<= max_events` (`4,096`), without ever splitting a batch (`R7.7a`).
3. **Fetch planned range (`XRANGE`):** Read only the planned range:
   ```text
   XRANGE P:{v:<id>}:events <after_version + 1>-0 <page_end>-18446744073709551615 COUNT 512
   ```
   Loop with `COUNT 512` if the planned range contains `> 512` events (at most
   `ceil(4,096 / 512) = 8` calls for normal pages); because `page_end` is
   already bounded on both total wire bytes and total event count in step 2,
   every single server reply AND the combined page stay within budget. Group
   entries by `bv` and verify dense sequencing (`first_bv == after_version + 1`,
   each `bv == prev_bv + 1`). Event publication must include peak-RSS tests for **both**
   `4 MiB` single-event batches and dense tiny-event pages (`4,096` events)
   confirming bounded server and client memory.
4. **Prune-race handling (including empty `XRANGE`):** Because `meta`,
   `events:idx`, and `XRANGE` run in separate round trips, a concurrent
   `sfs_prune_event_log` can advance `event_log_prune_floor` between steps
   (including pruning the entire planned `[after_version + 1, page_end]`
   range so `XRANGE` returns `[]`). If `events:idx[after_version + 1]` is
   missing, OR `XRANGE` returns empty (`[]`), OR `first_bv > after_version + 1`,
   OR `last_bv < page_end`, re-read `meta.event_log_prune_floor`: if
   `after_version < new_floor`, return `RebootstrapRequired`; otherwise fail
   closed with `ReplayGap`.

### 5.2 Ephemeral Pub/Sub separation

- Subscribers use a dedicated connection for `P:{v:<id>}:ch:meta` and
  `P:{v:<id>}:ch:lock`.
- Publishers never send a hint before the write is durable. The client runs
  `PUBLISH` only after `WAITAOF 1 0` returns `numlocal >= 1` (or after the
  dedup AOF barrier), so a failed or unknown durable write wakes no peer. A
  peer woken by a hint still re-reads durable state; the payload is never
  trusted as data.
- Messages sent while disconnected are lost (`R7.3`), and slow subscribers
  may be dropped at `client-output-buffer-limit pubsub` (`R7.5`).
- Every subscribe/reconnect emits `ChangeNotification::Reconnected` and
  triggers an immediate bounded replay poll; a periodic safety poll (30 s for
  locks, configured interval for metadata) guarantees progress even if
  Pub/Sub is ACL-restricted (`notify_failed = true`).

---

## 6. Crash Recovery, Unknown Outcomes, and Garbage Collection

### 6.1 Failure matrix across every write stage

| Failure point | Server durable state | Client recovery action | Safety guarantee |
| --- | --- | --- | --- |
| Disconnect before `FCALL` reaches server | Unchanged | Retry `publish_event_batch` (or replay first). | No duplicate, no version gap. |
| Server `SIGKILL` / kernel OOM mid-`FCALL` | Whole script absent from AOF (`R3.2` PASS on Redis/Valkey) | Reconnect, re-verify `noeviction`, replay `(local_cursor, head]`, retry unpublished batches. | Zero torn batches or partial fences. |
| `OOM` refusal before `FCALL` starts | Unchanged (`noeviction` refuses write; `R8.4`) | Surface retryable/storage-full error; do not advance local cursor. | Zero data loss or silent eviction. |
| `FCALL` succeeded, `WAITAOF 1 0` returns `[0, 0]` or times out | Write is in server RAM, **not** proven on disk (`R4.10`); may be lost if server restarts before fsync | Publisher treats outcome as **unknown** (never locally acknowledges as durable). **If the same connection stays open:** re-probe `WAITAOF 1 0` on that same connection until `[1, 0]`. **If the connection dropped / reconnected:** NEVER run `sfs_touch_aof_barrier` + `WAITAOF` alone, and NEVER rely on absence from a possibly pruned `events` stream as proof the batch was not applied. Instead, check the **prune-proof** `P:{v:<id>}:client:ack[<client_slot>]` record (or retry `sfs_publish_event_batch` with the exact same `bid = <client_slot>:<slot_seq>` and any `retained_publication_digest`): **(a) `last_acked_slot_seq >= target_slot_seq` (`duplicate`):** the batch WAS committed (even if `events` was already pruned past it) -> run `sfs_renew_session`/`sfs_touch_aof_barrier` + `WAITAOF 1 0` on that same connection before advancing local state (or rebootstrap if `local_cursor < event_log_prune_floor`, without republishing); **(b) `last_acked_slot_seq == target_slot_seq - 1`:** server definitely did NOT commit it -> republish idempotently with the same `bid` + `WAITAOF 1 0`; **(c) proof missing or ambiguous:** fail closed and **never auto-republish**; **(d) `client:ack[<client_slot>]` absent (operator retired the slot while the client held an unknown-outcome batch):** slot-retired recovery — move every unresolved batch of that slot into a local recovery quarantine in `redb` (local namespace state and payload stay intact and readable; nothing is deleted), rebootstrap from the current checkpoint, reserve a fresh `client_slot`, and surface the quarantined batches as an operator-visible degraded status; they are re-applied only by an explicit operator decision, never automatically. *(Peers may transiently read an un-fsynced in-RAM batch; on crash before fsync, peers detect head regression and rebootstrap.)* | Survives event-log pruning; never republishes a committed batch and never confirms a batch lost on restart. |
| Disconnect after `WAITAOF` committed, before client reads reply | Committed and fsynced on disk | Same prune-proof post-reconnect reconciliation via `client:ack[<client_slot>]` / `receipts`: if `last_acked_slot_seq >= target_slot_seq` (`duplicate`), confirm with `sfs_renew_session`/`sfs_touch_aof_barrier` + `WAITAOF 1 0` on that same connection before advancing cursor (rebootstrap without republishing if pruned past cursor); republish ONLY when `last_acked_slot_seq == target_slot_seq - 1`; fail closed if proof is unavailable. | Zero duplicate batches (even across event-log pruning), zero skipped versions, zero false confirmations. |
| Publisher crashes mid-checkpoint chunk upload | Partial `chk:blob:<gen>:*` keys exist; `chk:index`, `chk:active`, and `meta.checkpoint_*` unchanged | The next `sfs_begin_checkpoint` (by any lease holder) atomically moves the orphaned `<gen>` from `chk:staging` to `chk:reap`; the post-commit reclamation pass then unlinks `<= 64` chunks/step. | Readers never see an incomplete checkpoint; orphaned chunks are retired by the next publication and never leak. |
| Disconnect or error after `sfs_commit_checkpoint` was sent | Switch applied fully, partially (a write-order prefix), or not at all; possibly in memory only | Run `sfs_checkpoint_commit_status`. `committed`: confirm durability with a newer `WAITAOF 1 0` write, then acknowledge. `partial`: return `RepairRequired`, and the next `sfs_begin_checkpoint` repairs the prefix. `absent`: return the original error, and the next publication retires the staged generation. | No acknowledgement of a partial or un-fsynced switch; no chunk referenced by `chk:index` is ever reclaimed. |

**A different request after an unresolved unknown outcome.** When
reconciliation inside the publish call also fails (for example, the server is
still down), the adapter keeps the attempt as pending, bound to its
`(client_slot, slot_seq)`, its request fingerprint, and the request itself. The
next flush builds a new request from the local journal, with a new
`client_timestamp_ms` and possibly more events, so its fingerprint differs.

A different request never takes the pending sequence blindly, because the
pending request may have committed, or a delayed copy of it may still commit
after a reconciliation read. The adapter first republishes the pending request
at its own `(client_slot, slot_seq)`, fenced with the caller's live session
(the fingerprint does not bind the fence):

- **Committed now, or deduplicated because it (or a delayed copy) already
  committed.** The pending state is cleared and the call returns
  `IdempotentDuplicate`; the caller's request was not published. The local
  sequence advances only when `client:ack` reached `slot_seq`. A dedup by
  retained-publication receipt alone leaves `client:ack` at `slot_seq - 1`, so
  the sequence stays free for the next request.
- **Unknown outcome again.** The republish's own reconciliation runs. If it
  cannot read the server, that reconciliation's transport error is returned
  and the attempt stays pending.
- **Definite refusal.** Example: a retained purge that a concurrent trash
  policy change made stale (`RETAINED_STALE_EXPIRY`). Such a refusal can repeat
  forever. The adapter reconciles the pending request with its fingerprint and
  receipt digest. Lua checks `client:ack` only after the session fence, so the
  refusal alone proves nothing. Only `client:ack == slot_seq - 1` with no
  matching receipt (not committed) lets the caller's rebuilt request take the
  sequence in the same call. The refused request stays recorded for that
  sequence. If a delayed copy of it commits there first, the rebuilt request
  gets a `client_ack` CAS refusal. The adapter then reconciles the recorded
  request, and on a proven commit advances the sequence and returns
  `IdempotentDuplicate`. A proven commit during the first reconciliation
  returns `IdempotentDuplicate` directly. An ambiguous proof or a retired slot
  fails closed (`RepairRequired` or `LeaseLost`).

After a failed publication, other than a local oversized-event rejection
(`EventTooLarge`, which never reaches the server), the replication coordinator
replays one bounded event page, which acknowledges this client's own committed
batches. If that page does not cover the claimed events, the next flush first
reads the remote head and replays until the local cursor reaches it, at most 64
pages per flush. The same gate is set when the engine opens, because it lives
in memory while the local journal survives a restart.
It publishes nothing until the cursor reaches the head. Every batch committed
before the head was read, including a lost-reply publication, is then
acknowledged locally, so its events are never published again under a new
identity, even when new local events changed the next request's content.

### 6.2 Bounded garbage collection summary

Every growing key family has a bounded pruner (no `KEYS *`, no full scans):

| Resource | Index | Bound per step | Guard |
| --- | --- | --- | --- |
| Event log batches & size index | `events` (`STREAM`), `events:idx` (`HASH`) | `<= 64` batches (`XTRIM MINID` + `HDEL`) | maintenance fence + `min(published baseline, src_floor, cuts)` |
| Superseded & orphaned checkpoint chunks | `chk:reap` (`HASH`) | `<= 64` chunk keys per `UNLINK` | Generation absent from `chk:active` and from every `chk:index` manifest + zero live `chk:readers` pin |
| Expired inactive sessions | `sess:exp` (`ZSET`) | `<= 128` sessions (`MAX_PRUNE_SESSIONS`, `redis_engine/lua_library.rs`) | `lease_expires_at_ms < server_now_ms - retention`, retention caller-supplied (the replication loop uses 86,400 s); `client:ack` is never touched |
| Client-slot acks | `client:ack` (`HASH`) | 1 field per explicit call (no time-based pruner) | Owner `sfs_release_client_ack` with confirmed `final_slot_seq`, or operator `sfs_retire_client_slot` (`HDEL`, maintenance fence); retired slots leave no field. Never reclaimed by session expiry. |
| Expired file locks | `locks:exp` (`ZSET`) | `<= 128` records per `sfs_prune_expired_locks` | `score <= server_now_ms`; the pruned generation raises `locks:floor` before the record is removed |
| Payload GC candidates | `gc:cand` (`ZSET`) | `<= 1,000` objects (`MAX_JANITOR_ELIGIBILITY_BATCH`) | maintenance fence + O(batch) reachability + watermark |
| Pruned deletion fences & closed reachability history | `gc:fences` (`ZSET`), `snap:reach:hist` | `<= 1,024` objects (`JANITOR_DELETION_FENCE_PRUNE_BATCH_ROWS`) | maintenance fence + watermark floor + object unpinned by all active `snap:cuts` |
| Publication idempotency receipts | `receipts:ver` (`ZSET`) | Deferred: no pruner (`sfs_prune_receipts` is not implemented, lifecycle phase 7) | PostgreSQL never deletes receipts in production, so no Redis pruner is added. The receipt rows grow until a later decision adds a pruner. |
| Finalized trash authority orphans | `trash:auth` | Deferred: no pruner (`sfs_prune_trash_orphans` is not implemented, lifecycle phase 7) | PostgreSQL never deletes `trash_entry_authority`. An age-only rule could drop authority that a client's unsettled purge still needs, so no pruner is added. |
| Deleted snapshot catalog & proofs | `snap:cat` | `<= 64` proof keys per `UNLINK` | maintenance fence + `lifecycle == "deleted"` + zero `snap:mounts` |

---

## 7. Sample Workloads, Memory Budgets, and Page Sizing

All sizing below uses real codebase defaults (`crates/studiofs-meta/src/`) and
exact Redis OSS 8.0.3 / Valkey 8.1.3 measurements from server qualification run
`20261206T013205Z-06857d`.

### 7.1 Protocol operational limits

| Parameter | Default / Cap | Source / Rationale |
| --- | --- | --- |
| `MAX_PUBLISH_BATCH_BYTES` | `4 MiB` (payload) / `8 MiB` (wire) | Bounds Lua `ARGV` + `maxmemory` overshoot (`R1.9-edge-fcall`: 3×1 MiB overshot by 5.41 MiB Redis / 3.50 MiB Valkey) and matches `REPLAY_MAX_BYTES_PER_PAGE`; client-side splittable batching targets `EVENT_INSERT_CHUNK_SIZE = 512` (`crates/studiofs-meta/src/shared_metadata/replication/batching.rs:16`) |
| `MAX_EVENTS_PER_PUBLISHED_BATCH` | `4,096` events | Aligned with `REPLAY_MAX_EVENTS_PER_PAGE` so a single published batch can never exceed replay page caps (1,000× larger than a 3–4 event unsplit child-purge group); violations fail closed with `SharedMetadataError::EventTooLarge` |
| `REPLAY_MAX_BATCHES_PER_PAGE` | `64` batches | Matches `DEFAULT_PG_SYNC_MAX_BATCHES_PER_PAGE` |
| `REPLAY_MAX_EVENTS_PER_PAGE` | `4,096` events | Caps per-event framing & memory even on tiny-event batches; matched at publish admission (`MAX_EVENTS_PER_PUBLISHED_BATCH`) |
| `REPLAY_MAX_BYTES_PER_PAGE` | `8 MiB` (exact wire) | Matches `DEFAULT_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE`; enforced against exact RESP-encoded batch wire bytes (with `cid <= 128 B`) at both publish admission and pre-`XRANGE` planning |
| `CHECKPOINT_CHUNK_BYTES` | `1 MiB` (`1,048,576` B) | Proven in `R8.4` (Redis 6.4 ms / Valkey 4.3 ms max PING vs `R8.2` 141.7 ms single-key) |
| `CHECKPOINT_PIPELINE_DEPTH` | `8` chunks | Proven in `R8.3` / `R8.4` (8 MiB max in-flight per client) |
| `DEFAULT_MAX_VERSION_LAG` / `DEFAULT_MAX_EVENT_PAYLOAD_BYTES` / `DEFAULT_MAX_CHECKPOINT_AGE_SECS` | `10,000` versions / `64 MiB` / `3,600 s` | `crates/studiofs-meta/src/shared_metadata/checkpoints/freshness.rs:11-13` |
| `PRUNE_MAX_BATCHES_PER_STEP` | `64` batches | Matches `DEFAULT_PG_EVENT_LOG_PRUNE_BATCHES` |

### 7.2 Sample Workload A — Steady-state publication and 10,000-version replay

- **Publish:** 3 concurrent clients publishing 100-event batches (~32 KiB
  serialized payload per batch).
  - Pipelined `WAITAOF 1 0` adds `~0.017 ms` median on Redis (`0.571 -> 0.588 ms`)
    and `~0.005 ms` on Valkey (`0.546 -> 0.551 ms`) (`R4.10-cost`).
- **Replay:** A lagging client catches up across `10,000` versions at
  100 events / `32 KiB` payload (`~57.6 KiB` estimated wire size including
  `256 B/event` framing) per batch (`~312.5 MiB` raw payload / `~562.5 MiB`
  estimated wire volume):
  - `REPLAY_MAX_EVENTS_PER_PAGE = 4,096` binds first (`40` batches = `4,000`
    events = `~2.3 MiB` estimated wire size per page, well below the `8 MiB`
    wire cap), completing in `ceil(10,000 / 40) = 250` bounded pages.
  - Each 40-batch page fetches `4,000` entries in `ceil(4,000 / 512) = 8`
    bounded `XRANGE` calls, keeping peak per-page server output and client
    memory `<= 8 MiB`.

### 7.3 Sample Workload B — 1 GiB and 2 GiB VPS profiles

Target minimum server: **1 GiB total RAM VPS** (`512–700 MiB` container
cgroup, `300–512 MiB` OS + kernel + AOF page-cache reserve).

Because Redis OSS and Valkey hold the active dataset in RAM, `maxmemory` MUST
leave headroom below the cgroup limit for:
1. Process & allocator overhead (`~100–120 MiB`, observed in `R8.4`: 256 MiB
   dataset -> 356–357.4 MiB container `MemUsage`),
2. Largest publication (`4 MiB`) + worst-case `maxmemory` overshoot
   (`5.41 MiB` Redis / `3.50 MiB` Valkey in `R1.9-edge-fcall`),
3. One checkpoint chunk (`1 MiB`) + client I/O buffers,
4. **AOF rewrite (`BGREWRITEAOF`) fork/COW overhead:** AOF is mandatory and
   `BGREWRITEAOF` forks a child process (`R4.10-rewrite`). COW peak memory
   during `BGREWRITEAOF` under write load was **not measured in server qualification**
   and MUST be measured in the backend matrix; operators should reserve
   additional COW headroom proportional to write rate during rewrites.

**Baseline steady-state formula (before COW reserve):**
```text
maxmemory <= cgroup_limit - process_overhead (~120 MiB) - headroom (~30 MiB)
```

| Server profile | Cgroup limit | Recommended `maxmemory` (`noeviction`) | Safe steady-state metadata + event tail | Overlap-safe single checkpoint (2× during switch) | server qualification `20261206T013205Z-06857d` evidence |
| --- | --- | --- | --- | --- | --- |
| **1 GiB VPS (tight)** | `512 MiB` | `<= 350 MiB` | `<= 64 MiB` events + `~30 MiB` indexes (`94 MiB`) | `<= 120 MiB` (`2× = 240 MiB`; total `334 <= 350 MiB`) | **Extrapolated / unmeasured for Redis/Valkey** (server qualification 512 MiB runs were Kvrocks-only; must be measured in the backend matrix). |
| **1 GiB VPS (standard)** | `700 MiB` | `450–520 MiB` | `<= 64 MiB` events + `~40 MiB` indexes (`104 MiB`) | `<= 165 MiB` at `450 MiB` (`2× = 330 MiB`; total `434 <= 450 MiB`); single `256 MiB` fits without overlap | **Measured (`R8.4`, `mem=700m maxmemory=450mb`):** 256 MiB single-key -> `OOM` refused cleanly (container alive ~69 MiB); 256 MiB chunked (1 MiB, pipe 8) -> **0.57 s / 6.4 ms max PING / 357.4 MiB** (Redis), **0.55 s / 4.3 ms / 356 MiB** (Valkey). *(2× overlap unmeasured.)* |
| **2 GiB VPS** | `1.5 GiB` (`1,536 MiB`) / `2.0 GiB` | `<= 1,350 MiB` (at 1.5 GiB) / `1,500 MiB` (at 2.0 GiB) | `<= 64 MiB` events + `~100 MiB` indexes (`164 MiB`) | `<= 580 MiB` at 1.5 GiB / `<= 650 MiB` at 2.0 GiB | **Measured (`R8.5`, `mem=2g maxmemory=1500mb`):** 1 GiB chunked write -> **2.10 s / 13.8 ms max PING / 1.114 GiB** end-of-write `MemUsage` (Redis), **2.00 s / 6.3 ms / 1.114 GiB** (Valkey). *(1.5 GiB cgroup and 2× overlap unmeasured.)* |

### 7.4 Sample Workload C — Maintenance, pruning, and Janitor GC

- **Event-log prune:** `<= 64` batches per `sfs_prune_event_log` call via
  exact `XTRIM MINID`.
- **Janitor reachability & deletion claim:** `<= 1,000` candidate objects per
  batch -> two `HMGET` calls (`snap:reach:open` + `snap:reach:hist`) +
  atomic `sfs_claim_object_deletions` script (O(batch), zero full scans).
- **Superseded checkpoint reclaim:** 256 MiB checkpoint = 256 chunks ->
  4 `UNLINK` calls of 64 keys each, non-blocking async free.

---

## 8. Cross-Backend Dump v6 / Load

`studiofs dump` and `studiofs load` move a volume between PostgreSQL and this
keyspace in either direction. The file format is Dump v6
([persisted-format-compatibility.md §11](../persisted-format-compatibility.md#11-dump-and-load)):
v5 plus `manifest.source_backend`, with byte fields as base64. A Redis
dump's `schema_revisions` are the `P:{global}:layout` components; load checks
them against `RedisLayoutComponent`.

**Export** (`metadata_admin::export_volume`) reads `meta`, the published
baseline `4:1` checkpoint from `chk:blob:*`, the `events` tail after it (paged
like replay), `proto` (or the backend baseline), `counters` and the layout
records, then re-reads `meta` and `proto` and fails if the head, checkpoint
or policy moved. An empty `cid` and a `cts` of 0 export as absent.
`next_client_slot` and `next_allocator_namespace` are stored as the last value
issued and exported as the next value to issue (+1), the PostgreSQL meaning.
The `snap:cat` entries whose `lifecycle` is not `deleted` are counted, as
PostgreSQL counts `snapshot_catalog`, so the CLI can refuse a volume with
Snapshot v2 entries; live `sess:data` sessions are refused before and after
the export.

**Restore** (`metadata_admin::restore_volume`) checks everything offline first
(baseline checkpoint encoding, rebindable format, decodable tail events), then:

1. installs the layout and library and reclaims an abandoned init of the name;
2. refuses an existing volume with the dumped name or UUID (`vol:names`,
   `vol:uuids`), naming `snap:*`, `gc:*` or `trash:auth` state as PostgreSQL
   does;
3. allocates a new volume ID (IDs are never reused), rebinds the format to it
   and the adapter's key prefix, and initializes the volume with the dumped
   crypto key and the settings at the dump's head;
4. `sfs_restore_volume_begin` (KEYS `meta`, `proto`, `proto:hist`, `counters`,
   `events`, `sess:data`) requires a pending volume at head 0 with no policy,
   events or sessions, writes the dumped policy at its own epoch, raises both
   allocator counters to at least the dumped last issued values (the dump's
   next value to issue minus one), and moves `version`, `checkpoint_version`
   and `event_log_prune_floor` to the checkpoint version;
   from here the load holds an admin session, registered at that policy epoch
   and renewed between calls, until step 8;
5. `sfs_restore_event_page` (KEYS `meta`, `events`, `events:idx`) appends
   whole batches that continue densely from an expected head (a CAS on
   `version`), at most 4,096 events and 4 MiB payload per call, under the
   publication wire caps; the stream ID is the batch version and the batch ID
   `restore:<version>`;
6. seeds `trash:auth` and settings through `sfs_seed_trash_authority`, at most
   4,096 records per call, renewing the session between calls;
7. `sfs_restore_reachability` (KEYS `meta`, `snap:iref`, `snap:refcnt`,
   `snap:reach:open`) seeds the current references of the dumped head: the
   checkpoint's published objects per inode, folded with the tail by the
   publication rule (`fold_inode_objects`), at most 4,096 objects per call (a
   large file's list continues in the next call). Each object gets a refcount
   and an open interval at the restored head, as if publication had built
   them from head 0. Without them the Janitor would grant deletion claims for
   live migrated objects, which have no `gc:uploads` record and no
   `snap:refcnt` entry, whenever its local reference set lacked them;
8. publishes the checkpoint at the dumped head under that session and a
   checkpoint lease, then closes the session.

The restore functions refuse unless the checkpoint is still `pending`, so a
published volume is never modified. A pending volume is never mountable: it
has no `chk:index` baseline, so `sfs_pin_checkpoint` gives a client nothing to
bootstrap from, and without a bootstrap no client registers the session that
publication requires. A load that fails before step 8 leaves such a volume;
the reclaim fence of `sfs_begin_destroy` no longer requires head 0 for this
reason (only an unpublished checkpoint, no live session and the five-minute
stage age), so a rerun reclaims it once the failed load's session expired. A
load that is still running keeps its session live, so a concurrent rerun
cannot fence it.

Not carried, as with PostgreSQL: Snapshot v2 state, reachability history,
the upload/deletion ledger, `client:ack` and watermarks. The CLI refuses a
volume with Snapshot v2 entries unless `--allow-snapshots` is given.

---

## 9. Clean-Room Architectural Comparison with the reference implementation (`pkg/meta/redis.go`)

*(Read-only architectural notes from server qualification §6 inspecting
`juicedata/juicefs` v1.4.2 commit `46af7afa9f81`; zero upstream code copied.)*

| Dimension | the reference implementation `pkg/meta/redis.go` | StudioFS Redis Protocol (ADR 0020) | Why StudioFS differs |
| --- | --- | --- | --- |
| **Transaction primitive** | `WATCH`/`MULTI`/`EXEC` retry loop (up to 50 retries, in-process striped lock); Lua used only for two read-only lookups | Atomic `FUNCTION LOAD`/`FCALL` Lua scripts with declared `{v:<id>}` keys and strict validate-before-write | StudioFS serves foreground IO from local `redb`; remote writes are coarse-grained fenced batch publications that must atomically co-commit head, events, receipts, trash CAS, ACLs, reachability, and watermarks in one round trip. |
| **Durability verification** | Warns when `aof_enabled == 0`; does not check `appendfsync` or `WAITAOF` | Fail-closed per-publication same-connection `WAITAOF 1 0` (`numlocal >= 1`) + startup `CONFIG` diagnostics | server qualification `R2.1`/`R4.10` proved `everysec` and runtime `no-appendfsync-on-rewrite yes` can acknowledge non-fsynced writes. |
| **Eviction guard** | Reads `maxmemory_policy` at startup, attempts `CONFIG SET noeviction`, logs on failure | Fail-closed `noeviction` verification on every connection and poll cycle | Silent eviction of metadata keys would corrupt dense event history and reachability intervals. |
| **Clocks & leases** | Client wall clock (`time.Now()`) | Server `TIME` inside Lua scripts; never key TTL for correctness | publication fence/maintenance capabilities fencing tokens and lease takeovers require a single monotonic authority immune to client clock skew. |
| **Notifications** | No Pub/Sub for metadata; optional RESP3 invalidation + TTL | Ephemeral `PUBLISH` by the client after `WAITAOF` confirms the write + mandatory replay poll on `Reconnected` | Event stream is the sole source of truth; ACL-denied `PUBLISH` must never fail a durable publication (`R1.5e-notify-acl`). |
| **Kvrocks** | Not targeted at v1.4.2 | Explicitly rejected fail-closed until a `WATCH`/`MULTI`/`EXEC` crash-atomicity spike succeeds | Lua crash-atomicity failed on Kvrocks 2.12.1 (`R1.5e-crash`, `R3.2`); StudioFS refuses unsafe backends rather than weakening fencing. |
