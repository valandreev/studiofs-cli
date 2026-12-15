# Redis-compatible shared metadata backend: feasibility evidence

Status: spike result, 2026-12-06. Input to Redis protocol (keyspace and transaction
protocol) and transport admission (connection, probing and safe configuration).

## 1. Verdict

**Conditional GO for Redis OSS and Valkey. NO-GO for Kvrocks with the
script-based publication design.**

- **Redis OSS 8.0.3 and Valkey 8.1.3** with `appendonly yes`,
  `appendfsync always`, `no-appendfsync-on-rewrite no` and `noeviction`, plus
  a same-connection `WAITAOF 1 0` after every publication, provide everything
  the publication path needs (section 5.1). A
  validate-then-write Lua script that declares all of its keys runs
  serialized. Its effects survive SIGKILL all-or-nothing. In the measured
  steady state (no AOF rewrite running), every acknowledged write was fsynced
  before the reply (R2.2), and no acknowledged publication was lost in 1,000
  ACK-then-SIGKILL batches per profile (5 rounds × 200).
- **An acknowledgement alone is not a durability proof, even with
  `appendfsync always`.** With `no-appendfsync-on-rewrite yes` set at runtime,
  a publication acknowledged during an AOF rewrite was not on disk: the
  same-connection `WAITAOF 1 0` returned `[0, 0]` (R4.10). The durability
  guarantee therefore rests on that per-publication `WAITAOF`, on every
  deployment, not only under restricted ACLs.
- **Kvrocks 2.12.1** does not give Lua scripts transactional semantics. A
  script killed midway leaves its earlier writes durable. Other clients read a
  running script's uncommitted writes. Scripts only exclude each other on keys
  declared in `KEYS`. A Lua publication on Kvrocks can therefore tear or
  interleave, so Kvrocks is **unsupported** for shared metadata.
  `WATCH` + `MULTI/EXEC` works on Kvrocks (R1.3). Whether `EXEC` is atomic
  under a crash was not observed (R3.4 is inconclusive), so that route is
  noted for later work only (section 5.3).
- A safe append/commit mechanism exists, so the spike does not fail as a
  whole. The Redis implementation path continues for Redis/Valkey only.
- **server evaluation follow-up (Microsoft Garnet 2.2.14, EloqKV 1.3.8, EloqData Lavik
  0.3.2)**: all three are NO-GO for shared metadata. Lavik is Apache-2.0. Their
  evidence and admission analysis are in `garnet-eloqkv-backend-feasibility.md`.
  That report does not change the verdicts above (section 5.5).

## 2. Harness and pinned servers

The harness is `tools/redis-compat/` (Python stdlib, Docker). See its
`README.md` for commands. Probe modules record every result as `PASS`, `FAIL`,
`LIMIT`, `INFO`, `UNSUPPORTED` or `ERROR`. A run writes
`target/redis-compat/<run-id>/results.json` and `summary.md`.

| Server | Image (pinned in `tools/redis-compat/servers.py`) | Profiles |
| --- | --- | --- |
| Kvrocks 2.12.1 | `apache/kvrocks:2.12.1@sha256:90ec5402…dc89c` | `sync` (`rocksdb.write_options.sync yes`), `nosync` (upstream default), `sync-lowram` (2 workers, 64 MiB block cache, 16 MiB write buffers) |
| Redis OSS 8.0.3 | `redis:8.0.3@sha256:be0a135f…155de0` | `aof-always`, `aof-everysec`, `volatile` (no AOF, no RDB) |
| Valkey 8.1.3 | `valkey/valkey:8.1.3@sha256:fea8b3e6…18571` | same as Redis |

Evidence host: Docker 29.8.2, linux/arm64 VM (Docker Desktop, 10 CPU, 8 GiB).
The reference run is listed in section 8.

**SIGKILL scope.** A container SIGKILL keeps the kernel page cache. The R2.1
and R3.2 results prove process-crash behavior. They do not prove power-loss
durability. For power loss, the evidence is the fsync syscall count per
acknowledged write (R2.2, measured with `strace` on the server process).

## 3. Compatibility matrix

Requirement numbers map to the primitives in
`docs/architecture/shared-metadata-protocol.md` section 6. Status columns give
the result for the durable profile (`kvrocks/sync`, `*/aof-always`) unless the
row says otherwise.

### 3.1 Atomic fenced publication (primitive 1, `AtomicMultiRecordPublication` + `ServerSidePublicationFencing`)

| Req | Probe | Kvrocks | Redis | Valkey | Evidence |
| --- | --- | --- | --- | --- | --- |
| R1.1 | `MULTI/EXEC` with a runtime error | applied, no rollback | applied, no rollback | applied, no rollback | `SET a; LPUSH a (WRONGTYPE); SET b`: both SETs applied on all three |
| R1.2 | `MULTI/EXEC` with a queue-time error | EXECABORT, nothing applied | same | same | |
| R1.3 | `WATCH` conflict | PASS | PASS | PASS | EXEC returns nil and the losing write is absent |
| R1.4 | Lua error after a write | no rollback | no rollback | no rollback | the write before `WRONGTYPE` or `redis.error_reply` persists |
| R1.5a-d | Partial fenced publication script (keys derived from ARGV, `numkeys=0`) | PASS (serial) | PASS | PASS | format, write requirement, epoch, fencing token, server-TIME lease, pending-delete object: each refuses with zero writes (full keyspace snapshot equal). A duplicate receipt returns the stored version. 259 binary payloads (every byte 0x00..0xff) round-trip through explicit-id `XADD`. No ACL or trash state; R1.5e covers those |
| R1.5e-success | Representative end-to-end publication: 14 declared keys under one `{volume}` hash tag | PASS | PASS | PASS | one call: head bump, 3 binary events, publication receipt, reachability, watermark `max`, trash authority CAS `0→1` plus trash receipt, 2 ACL sets plus 1 ACL delete, and a `PUBLISH` of the version. All 13 side effects verified |
| R1.5e-fences | Each fence of the end-to-end script | PASS | PASS | PASS | 9 refusals with zero writes: format, write requirement, epoch, fencing token, expired lease, pending-delete object, settings expiry revision, trash CAS mismatch, trash receipt already consumed. A duplicate publication receipt returns `duplicate` with zero writes |
| R1.5e-concurrency | 4 × 200 end-to-end publications, plus 50 rounds of 2 clients racing one trash CAS | PASS | PASS | PASS | dense versions 1..800, 2400 events, 800 receipts, trash receipts and ACL rules. Exactly one CAS winner per round; the loser is `FENCED trash-cas`; final revision 50 |
| R1.5e-notify-acl | End-to-end publication by a user with key access but no channel permission | n/a (no channel ACLs tested) | PASS with `redis.pcall`: returns the version plus `notify-failed`, state complete, retry `duplicate`. Hazard with `redis.call`: an error after the batch was written | same as Redis | plain `PUBLISH` is `NOPERM`; channel ACLs also apply inside scripts |
| R1.5e-crash | SIGKILL during the end-to-end script, between the event appends and the remaining writes, while it provably runs | **FAIL**: `head` and `events` persisted without receipt, ACL or trash writes, 2/2 | PASS: no change, 2/2 | PASS: no change, 2/2 | Kvrocks showed the uncommitted head to another client before the kill. Redis/Valkey answered `BUSY` |
| R1.6 | 2 × 300 concurrent publications, keys derived from ARGV | **FAIL** (11 of 13 runs) | PASS | PASS | Kvrocks: head 589, 585 receipts, 1171 stream entries for 600 calls; `XADD` id errors. With declared keys the same load passes on Kvrocks (R1.5e-concurrency, R3.1) |
| R3.1 | 4 × 500 concurrent scripts, keys declared in `KEYS` | PASS | PASS | PASS | dense versions 1..2000 |
| R3.1 | the same with `numkeys=0` | **FAIL** | PASS | PASS | Kvrocks: 245 errors, 307 duplicate versions, head 1456 |
| R3.2 | SIGKILL while a script provably runs (reply unread, 12 s script) | **FAIL**: partial state durable, 2/2 | PASS: nothing survives, 2/2 | PASS: nothing survives, 2/2 | the marker written first is present after restart, the final counter absent |
| R2.3 | SIGKILL during a 20,000-key script that spins after writing half of the keys; the kill is counted only when `BUSY` was seen and the reply was unread | **FAIL**: 3/3 in flight, hundreds to ~1,300 of the 20,000 keys persisted (varies per trial), head not bumped | PASS: 3/3 in flight, nothing persisted | PASS: same as Redis | Before the review fix, Redis/Valkey trials ended before the kill and were wrongly reported as PASS. They are now real mid-script kills, and a run with no in-flight trial reports LIMIT |
| R3.3 | Another client reads during a running script | **FAIL**: dirty read of the uncommitted marker | blocked (`BUSY` after 5 s) | blocked (`BUSY`) | |
| R3.4 | 1.5 M-command `EXEC` visibility polled every 1 ms | INFO: inconclusive | INFO | INFO | EXEC finished before the first poll |
| R2.4 | Lost reply or lost request, then a retry with the same receipt | PASS 10/10 (one torn attempt in an earlier run of the old probe) | PASS 10/10 | PASS 10/10 | Odd iterations kill right after sending: the first attempt applied and the retry returned `duplicate`. Even iterations SIGSTOP the server before sending: the request was never applied and the retry returned `ok`. Both branches ran 5 times. An iteration passes only if exactly one complete batch exists (head, receipt and all 3 events, nothing beyond head). A torn first attempt fails it |
| R1.7a | 2,000 declared keys in one script | PASS (2.9 s) | PASS (5 ms) | PASS | |
| R1.7b | 8 MiB and 64 MiB `ARGV` | PASS | PASS | PASS | `proto-max-bulk-len` = 512 MiB on all three |
| R1.7c | `EVALSHA` after SIGKILL + restart | cache survived | `NOSCRIPT` | `NOSCRIPT` | the script cache is not durable on Redis/Valkey |
| R1.7d | `FUNCTION LOAD`/`FCALL` after SIGKILL + restart | PASS | PASS | PASS | functions are persisted |
| R1.9 | Publication at the memory limit (`noeviction`), as EVAL, `#!lua` EVAL and FCALL | n/a (no `maxmemory`) | PASS | PASS | used_memory above the limit: refused with `OOM`, zero writes. Starting just below the limit with 3 MiB of events generated inside Lua: applied completely (head, 3 events, receipt), and used_memory overshot `maxmemory` by 4-6 MB. No partial publication in any form |
| R1.7e | Long script: does another client's PING run while it is running? The script writes a start marker first, and PING is sent only after the start is proven | PING answered immediately (no serialization), no `SCRIPT KILL`. One earlier run saw PING held instead, so this classification is not reproducible | `BUSY` after 5 s. `SCRIPT KILL` → `UNKILLABLE` once the script has written | same as Redis | Before the review fix, a PING sent before the EVAL started could be misread as concurrency |

### 3.2 Acknowledgement durability

| Req | Profile | Lost ACKed batches (5 × 200, SIGKILL right after the last ACK) | fsync-family syscalls per ACKed write (R2.2) |
| --- | --- | --- | --- |
| R2.1 | kvrocks/sync | 0 / 1000 | 5.00 (`fdatasync`) |
| R2.1 | kvrocks/nosync | 0 / 1000 | 0.00: power loss can lose ACKed writes |
| R2.1 | redis/aof-always | 0 / 1000 | 1.00 |
| R2.1 | redis/aof-everysec | 0 / 1000 in the reference run; **199 / 1000** in one earlier run (one round lost all 199 ACKed batches); 0 / 1000 in six other runs | 0.01 |
| R2.1 | valkey/aof-always | 0 / 1000 | 1.00 |
| R2.1 | valkey/aof-everysec | 0 / 1000 in the reference run and five other runs; **597 / 1000** and **143 / 1000** in two earlier runs | 0.01 |
| R2.1 | redis, valkey / volatile | 1000 / 1000 (control) | 0 |

Both servers lost acknowledged writes under `everysec` even to a process
kill: Valkey in two of eight runs, Redis in one of eight.
The mechanism was not investigated. It does not change the
conclusion, because `everysec` is not a supported profile.

### 3.3 Server clock, leases, fencing tokens and locks (primitives 4 and 5)

| Req | Probe | Kvrocks | Redis | Valkey | Evidence |
| --- | --- | --- | --- | --- | --- |
| R4.1 | `TIME` inside a writing script | PASS | PASS | PASS | script TIME within 1 ms of the client's midpoint |
| R4.2 | Server-clock lease and monotonic fencing token | PASS | PASS | PASS | tokens 1, 2, 3 across holders. Renew and publish with a stale token are refused. Takeover 13-40 ms after server-clock expiry |
| R4.8 | Shared/exclusive lock lease with a generation counter | PASS | PASS | PASS | |
| R4.3 | Expired key on read paths (`GET`, `EXISTS`, `PTTL`, Lua `GET`, `KEYS`, `SCAN`) | PASS | PASS | PASS | no read path returned an expired key |
| R4.3 | `DBSIZE` / `INFO keyspace` | LIMIT: always 0, not a live count | LIMIT: counts 201 expired keys | LIMIT: same | never use counters for correctness |
| R4.4 | `PEXPIRE 1000` precision, measured in server time (acceptance `TIME` inside the PEXPIRE script, then the first poll that finds the key absent) | +0.7..8.5 ms | +0.5..12.2 ms | +2.3..11.5 ms | nothing expired early. An early expiry shorter than the ~10 ms poll interval would not be detected |

### 3.4 Versioned log and replay (primitive 3)

| Req | Probe | Kvrocks | Redis | Valkey |
| --- | --- | --- | --- | --- |
| R7.7a | `XRANGE (<after+1>-0 .. <target>-18446744073709551615)` never splits a batch | PASS | PASS | PASS |
| R7.7b | `XADD` with id ≤ top is rejected (server-side monotonicity) | PASS | PASS | PASS |
| R7.7d | `XTRIM MINID` prunes exactly the versions below N | PASS | PASS | PASS |
| R7.7e | `XREAD BLOCK` wakes on `XADD` | PASS | PASS | PASS |
| R7.8 | Sorted-set log alternative (`ZRANGEBYSCORE`, `ZREMRANGEBYSCORE`) | PASS | PASS | PASS |
| R7.9 | Stream and sorted set after SIGKILL + restart | PASS | PASS | PASS |

### 3.5 Change notification (primitive 7)

| Req | Probe | Kvrocks | Redis | Valkey |
| --- | --- | --- | --- | --- |
| R7.1 | 100 binary Pub/Sub messages, order and bytes | PASS | PASS | PASS |
| R7.2 | `PUBLISH` inside a writing script | delivered after the write is visible. Also delivered when the script then fails | same | same |
| R7.3 | Messages while disconnected | lost | lost | lost |
| R7.4 | Subscriber sees SIGKILL / SIGTERM | immediate `ConnectionClosed`, resubscribe works | same | same |
| R7.5 | Slow-subscriber bound (`client-output-buffer-limit pubsub`) | UNSUPPORTED: parameter rejected, 20 MiB backlog kept | PASS: dropped at the limit | PASS |
| R7.6 | Keyspace notifications | UNSUPPORTED | PASS | PASS |

### 3.6 Namespaces, configuration probing and restricted ACLs

| Req | Probe | Kvrocks | Redis | Valkey |
| --- | --- | --- | --- | --- |
| R4.5 | `SELECT 1` isolation | **FAIL**: returns OK but does not isolate. A key written "in db1" reads back from db0 | isolated | isolated |
| R4.5 | Kvrocks namespace (`NAMESPACE ADD`, `AUTH <token>`) | PASS: isolated | n/a | n/a |
| R4.6 | Capability checks as a restricted user | namespace user: `CONFIG GET` needs admin; `INFO` readable | `-@dangerous -config` user: `CONFIG GET`, `INFO`, `DEBUG` denied | same as Redis |
| R4.10 | Same-connection `WAITAOF 1 0` as the per-publication gate | n/a | PASS: pipelined cost +0.005-0.017 ms (≤ 0.03 ms in every run). With `no-appendfsync-on-rewrite yes` during a rewrite, the publication is acknowledged but `WAITAOF` returns `[0, 0]`; after the rewrite, `[1, 0]` | same | a connect-time `CONFIG` check would have accepted the unsynced acknowledgement |
| R4.9 | `no-appendfsync-on-rewrite` | n/a | default `no`, but `CONFIG SET … yes` works at runtime | same | with `yes`, AOF fsync is skipped during background rewrites |
| R4.6 / R4.7 | `WAITAOF 1 0 <ms>` after a write on the same connection | UNSUPPORTED (unknown command) | `[1, 0]` on always and everysec (everysec waits for the next fsync: 369 ms on Redis), also for the restricted user writing on its own connection. Error on volatile. Control: a fresh connection with no writes also gets `[1, 0]`, so a `WAITAOF` without a preceding same-connection write proves nothing | same |
| R8.6 | `CONFIG GET maxmemory-policy` | not exposed (no eviction concept) | `noeviction` (default) | `noeviction` (default) |

### 3.7 Large serving checkpoints and memory caps

| Req | Probe | Kvrocks | Redis | Valkey |
| --- | --- | --- | --- | --- |
| R8.2 | Single key 1/16/64/256 MiB, no cap | PASS. 256 MiB SET 0.61 s | PASS. 256 MiB SET 0.36 s, max PING stall 204 ms | PASS. 147 ms stall |
| R8.3 | 64/256 MiB as 1 MiB chunks, pipeline 8 | PASS | PASS | PASS |
| R8.4 | 1 GiB VPS: Kvrocks `sync-lowram` at 700m and 512m. Redis/Valkey at 700m with `maxmemory 450mb noeviction` | 256 MiB single key: **OOM-killed** (exit 137) at both caps. 256 MiB chunked and +1.5 GiB chunked: PASS (≤ 89 MiB RSS) | 256 MiB single key: refused with `OOM`, server alive. Chunked stops at `maxmemory` with `OOM` | same as Redis |
| R8.5 | 2 GiB VPS: 1 GiB in 1 MiB chunks, written and fully read back | PASS. Default 4 GiB block cache peaks at 1.37 GiB. With `block_cache_size 512` it peaks at 644 MiB | PASS (1.11 GiB) | PASS |

PING stall figures were measured while other probes shared the Docker VM. Treat
them as indicative, not as a ranking.

## 4. Selected primitives (Redis OSS / Valkey)

The following design rules come from the evidence. Redis protocol must adopt them.

1. **Publication is one server-side function call with every key declared.**
   Use `FUNCTION LOAD` + `FCALL` (persisted, R1.7d), or `EVAL` that falls back
   from `EVALSHA` on `NOSCRIPT`, because the script cache is lost on restart
   (R1.7c). Declare every touched key in `KEYS`. All keys of one volume share a
   hash tag (`{<volume-id>}`), so the same script works on a cluster slot.
2. **Validate everything, then write.** Neither Lua nor `MULTI/EXEC` rolls
   back after an error (R1.1, R1.4). The script performs all fence reads and
   checks first: format version, write requirement, publication epoch, session
   fencing token, server-`TIME` lease expiry, idempotency receipt, upload
   deletion fence, settings expiry revision, trash authority CAS and trash
   receipt. It returns a typed refusal before its first write. After the first
   write, no code path may raise. R1.5b and R1.5e-fences demonstrate that
   refusals leave zero writes.
3. **Crash atomicity comes from the server, not the script.** Redis and Valkey
   propagate a script's effects as one unit to the AOF, and a script killed
   midway leaves nothing (R3.2, and R1.5e-crash for the end-to-end script). This is the property that rules Kvrocks out.
4. **Dense versions and replay.** `INCR` the per-volume head inside the
   script. Append events with explicit stream ids `<version>-<seq>` (R1.5d,
   R7.7b). Replay with `XRANGE` from `<after+1>-0` to
   `<target>-18446744073709551615` (R7.7a). Prune with `XTRIM MINID`, guarded
   by the maintenance fence in the same script (R7.7d).
5. **Idempotent retry.** The receipt hash is checked before any write, so a
   retry after a lost reply returns `duplicate` with the original version
   (R1.5c, R1.5e-fences, R2.4).
6. **Leases on the server clock only.** Read `redis.call('TIME')` inside the
   script and compare it to stored expiry fields (R4.1, R4.2, R4.8). Do not use
   key TTLs as the fence. `PEXPIRE` may only clean up abandoned keys (R4.3,
   R4.4).
7. **Notifications are hints, and their failure is never fatal.** Publish from
   inside the publication script, after the writes (R7.2), with `redis.pcall`,
   never `redis.call`. On an error, the script still returns the version plus a
   `notify-failed` marker. With `redis.call`, a user who may write keys but has
   no channel permission gets `ERR ACL failure in script: No permissions to
   access a channel` after the batch is already written, so a committed
   publication would look like a failure (R1.5e-notify-acl-hazard). With
   `redis.pcall`, the same user gets `{ok, version, notify-failed:…}` and a
   retry returns `duplicate` (R1.5e-notify-acl). Messages sent while a subscriber is disconnected
   are lost (R7.3), so every reconnect triggers a mandatory poll
   (`ChangeNotificationKind::Reconnected`). Disconnects were detected
   immediately (R7.4).
8. **Checkpoints are chunked.** Store serving checkpoints as ≤ 1 MiB chunks
   under a manifest key that the publication or checkpoint function switches
   atomically. A single 256 MiB value is refused under `maxmemory` (R8.4),
   stalls the event loop for hundreds of milliseconds (R8.2), and OOM-kills a
   low-RAM Kvrocks.
9. **Scripts stay short.** A running script blocks every other client and
   becomes `BUSY` after 5 s (R1.7e, R3.3). A publication's size must be bounded
   so the script finishes in milliseconds. A 2,000-key script took 5 ms on
   Redis.
10. **No mid-script OOM, but bounded overshoot.** The concern is that a later
    write in the script could fail with `OOM` after earlier writes succeeded.
    That did not happen in any form (R1.9). Functions and `#!lua` scripts are
    checked for OOM before they start. A legacy EVAL is checked at its first
    write. Once a script has started writing, its later writes are not
    refused, so a publication either fails before writing anything or
    completes. The cost is that a publication may push used_memory past
    `maxmemory` by its own size: 4-6 MB for a 3 MiB batch in R1.9. The
    adapter must bound the batch size, and operators must keep headroom
    between `maxmemory` and the process memory limit (section 5.1). The other
    mid-script errors are excluded by validation, not by the server: wrong key
    types (the keyspace fixes every key's type) and stream id collisions (ids
    come from the validated head). A writing script also cannot be stopped
    with `SCRIPT KILL`. Redis only allows `SHUTDOWN NOSAVE`, which loses the
    whole script (R3.2).

## 5. Supported configurations and what can be promised

### 5.1 Self-hosted Valkey 9.2.1: certified; Redis OSS ≥ 8.0.3 and Valkey ≥ 8.1.3: compatible

The server matrix certifies Valkey 9.2.1 (`valkey/valkey:9.2.1`, pinned by digest).
Every Redis test gate runs on that image (section 8). Redis OSS ≥ 8.0.3 and
other Valkey releases ≥ 8.1.3 pass the same admission checks and stay
admitted as compatible, but the 0.2.7 tests do not run against them. The
operator-facing matrix is in `docs/redis-operations.md`.

Required configuration:

- `appendonly yes` and `appendfsync always`. With `always` and no rewrite
  running, every acknowledged publication was fsynced before the reply (R2.2)
  and survived SIGKILL (R2.1). This is the configuration that makes the
  per-publication `WAITAOF` return promptly. It is not the proof by itself
  (R4.10, condition 2 below).
- `no-appendfsync-on-rewrite no` (the default, R4.9). With `yes`, the server
  skips AOF fsync while a background rewrite runs, so `appendfsync always`
  would no longer mean an acknowledged write is on disk.
- `maxmemory-policy noeviction` (the default, R8.6). Eviction would silently
  delete metadata.
- `maxmemory` sized for the full metadata dataset plus chunked checkpoints.
  Redis and Valkey hold everything in RAM. Under `noeviction`, an overflow
  becomes a refused write (`OOM`), not data loss (R8.4).
- Headroom between `maxmemory` and the process or cgroup memory limit of at
  least the largest allowed publication plus one checkpoint chunk. A
  publication that starts just below `maxmemory` completes and overshoots it
  (R1.9). Without headroom, the kernel OOM killer would end the process, and
  the publication would be lost as a whole (R3.2), not torn.
- A database index of 0, or a dedicated database. `SELECT` isolates on these
  servers (R4.5).

Runtime verification, failing closed. Two independent conditions
must both hold before a read-write mount. Neither one substitutes for the
other.

1. **No eviction (checked on every connection and on every poll cycle).**
   Prove `maxmemory-policy noeviction` with `CONFIG GET maxmemory-policy`, or
   with the `maxmemory_policy` field of `INFO memory`. `WAITAOF` says nothing
   about eviction: a write that was fsynced can still be evicted later. If
   neither source is readable, as for the restricted user in R4.6, refuse
   read-write. The policy can change at runtime, like the AOF settings (R4.9),
   and no per-write server reply proves it. A switch to an evicting policy
   between two checks is a residual risk the client cannot close. Operators
   must treat `maxmemory-policy` as fixed configuration.
2. **Durable acknowledgement (checked on every publication).** The client
   sends `WAITAOF 1 0 <timeout>` on the **same connection** as the
   publication call, pipelined right after it, with no other command in
   between. It accepts the publication only when `numlocal ≥ 1`. This is
   required on every deployment, including self-hosted servers whose `CONFIG`
   is readable:
   - Settings can change while a connection stays open. R4.10 switched
     `no-appendfsync-on-rewrite` to `yes` during a background rewrite. The
     publication was still acknowledged under `appendfsync always`, but
     `WAITAOF 1 0 200` returned `[0, 0]`: the write was not on disk. After the
     rewrite, `WAITAOF` returned `[1, 0]` again. A `CONFIG` check made at
     connect time, or per reconnect, would have accepted that acknowledgement.
   - The cost is negligible: pipelined after the publication, `WAITAOF` added
     at most 0.03 ms to the median round trip on Redis and Valkey in every
     run (R4.10).
   - `WAITAOF` only covers earlier writes sent on that connection, so a pool
     must not hand the connection to anyone else, or switch connections,
     between the call and its `WAITAOF`. It returned `[1, 0]` to a restricted
     user (R4.6) and returns an error when AOF is off (R4.7). A fresh
     connection with no writes also gets `[1, 0]`, so the write must come
     first (R4.6 control).
   - A `duplicate` reply (receipt already present) writes nothing on this
     connection, so a following `WAITAOF` proves nothing about the original
     publication, which another connection may have written. The client must
     make one small write on the same connection (for example, its own session
     heartbeat field), and then `WAITAOF`. AOF appends in execution order, so
     an fsync that covers the later write also covers the original one. This
     rule follows from the documented `WAITAOF` semantics. The harness did not
     test it.
   - `CONFIG GET appendonly`, `appendfsync` and `no-appendfsync-on-rewrite`
     (R2.2, R4.9) remain useful as a startup diagnostic, so that an unsafe
     configuration is refused with a clear message before any publication.
     They are not the per-publication proof.
- If either condition cannot be proven, refuse to mount read-write.

`appendfsync everysec` is **not** supported. Valkey and Redis both lost acknowledged writes to
a process kill (R2.1). A configuration of `everysec` plus `WAITAOF` on every
publication may be acceptable, but it has no crash evidence yet. It stays
uncertified until a probe kills the server right after a `WAITAOF`-confirmed
publication.

### 5.2 Kvrocks 2.12.1: unsupported

The publication script is not crash-atomic (R1.5e-crash, R3.2, R2.3) and not isolated from
readers (R3.3). Concurrent scripts exclude each other only on declared keys
(R3.1). Kvrocks also lacks `WAITAOF` (R4.7) and has no slow-subscriber bound
(R7.5) and no keyspace notifications (R7.6). `SELECT` returns OK without
isolating (R4.5), and `CONFIG` requires the admin password (R4.6). Positive
results are recorded for any future reassessment:

- `rocksdb.write_options.sync yes` fsyncs every acknowledged write (5
  `fdatasync` per write, R2.2). The upstream default `no` fsyncs nothing.
- Low-RAM operation works with chunked values (R8.4). A 2 GiB cgroup survives
  the default 4 GiB block cache under a 1 GiB working set, but the block cache
  should be capped (R8.5).

### 5.3 Possible Kvrocks route (not part of this decision)

A `WATCH` + `MULTI/EXEC` compare-and-set could avoid Lua on
Kvrocks. `WATCH` aborts conflicting transactions correctly (R1.3). Before this
route is considered, a follow-up must prove three things: `EXEC` is atomic
under SIGKILL (R3.4 could not land a kill inside `EXEC`), `EXEC` writes are
invisible to readers until commit, and all fence reads can be covered by
`WATCH`. Until then, `SharedBackendProfile::require(ServerSidePublicationFencing)`
must fail closed on Kvrocks.

### 5.4 Redis Cloud (including Flex): not certified

None of these findings certifies a managed service. A successful RESP
connection proves nothing about its storage semantics. The following points
apply:

- Managed ACLs typically hide `CONFIG` and parts of `INFO`. The adapter cannot
  read `appendfsync` or `maxmemory-policy` there (R4.6 shows the self-hosted
  equivalent).
- Both section 5.1 conditions apply separately. `noeviction` must be proven
  through `INFO memory` (`maxmemory_policy`) or `CONFIG`. Durability must be
  proven by a same-connection `WAITAOF 1 0` after every publication.
- What can be promised, if both hold and the service accepts `FCALL`/`EVAL`
  with declared keys: the publication has the same atomicity and local-fsync
  guarantees as self-hosted Redis with `appendfsync always`. If `WAITAOF` is
  rejected or returns `numlocal = 0`, refuse read-write mounts.
- What cannot be promised: anything on a plan where `noeviction` cannot be
  read. A successful `WAITAOF` does not protect metadata from later eviction,
  so such a plan is unsupported. Flex places part of the dataset on flash, so
  the large-value memory results in R8 do not transfer to it.
- Certification requires running this harness's atomicity, durability and
  semantics probes against a real account, with credentials supplied outside
  the repository. That was not possible in this spike.

### 5.5 Garnet 2.2.14, EloqKV 1.3.8 and EloqData Lavik 0.3.2: unsupported

All three servers were evaluated with the same harness and requirements as
Redis OSS and Valkey, in `garnet-eloqkv-backend-feasibility.md`. None may back
shared metadata:

- **Garnet 2.2.14** fails crash atomicity of a publication script under
  `SIGKILL` (R1.5e-crash, R3.2, R2.3) even with `--lua-transaction-mode`, and
  has no `WAITAOF` (R4.7). Its `noeviction`-equivalent setting cannot be read
  (R8.6).
- **EloqKV 1.3.8** has no `TIME` inside Lua (R4.1), so it cannot enforce
  server-clock leases or fencing in a script. An expired key read through
  `EVAL` hangs the connection (R4.3). Native transactions do not abort on
  intermediate failures (R1.3-acid, R1.1-acid). It has no `WAITAOF` and no
  `ACL` (R4.7, R4.6). Its licence is GPLv2/AGPLv3, so it may only be used as
  an external, user-operated server, never vendored (companion document,
  section 5).
- **EloqData Lavik 0.3.2** (Apache-2.0) has no `TIME` in Lua (R4.1), so it
  cannot enforce server-clock leases or fencing in a script. It has no `WAITAOF`
  or `ACL` (R4.7, R4.6), and it makes no fsync per write (R2.2: 0 fsync-family
  calls over 300 ACKed writes). Its crash-atomicity rows pass (R1.5e-crash, R3.2,
  R2.3). The NO-GO rests on the clock, durability-fence and verification gaps
  (companion document, section 7).

The `studiofs-meta` transport refuses all three by its identification rules
(`redis_transport/probe.rs`). It has no Garnet-, EloqKV- or Lavik-specific gate.

## 6. Upstream comparison: external Redis engine (clean room)

Reference: juicedata/juicefs `v1.4.2` (commit `46af7afa9f81`), read only. No
upstream code was copied into this repository. These are prose notes, checked
against the source at that tag.

- **Mutations** run as `WATCH`/`MULTI/EXEC` transactions through one
  transaction helper in `pkg/meta/redis.go`. It retries up to 50 times with
  randomized, quadratically growing backoff, holding an in-process striped lock
  across retries. Watch conflicts and `EXECABORT` are retried. Connection EOFs
  and timeouts are not retried, because retrying is unsafe for non-idempotent
  transactions.
- **Lua** is used only for two read-only lookup scripts, and only without a key
  prefix. `NOSCRIPT` causes a reload and a retry. No write path uses Lua.
- **Kvrocks** is not mentioned anywhere in the code or docs at that tag. No
  `rocksdb.write_options.sync` handling exists. The client only warns when
  `aof_enabled` is 0. It does not check `appendfsync`.
- **Locks**: BSD and POSIX locks live in per-inode hashes keyed by session and
  owner. Dead-session cleanup removes them outside any transaction.
- **Safety checks**: the client reads `maxmemory_policy` from `INFO` at startup
  and attempts `CONFIG SET noeviction`. Every failure only logs a warning.
- **Clocks**: session expiry and stale-session cleanup use the client's clock
  (`time.Now()`). There is no `TIME` call.
- **Notifications**: there is no Pub/Sub for metadata. An optional client-side
  cache uses RESP3 invalidation pushes plus a TTL.
- **Low-RAM Kvrocks**: no guidance in the docs.

Contrast: the reference implementation makes every foreground metadata operation a shared-store
transaction, with advisory safety checks and client clocks. StudioFS serves
foreground operations from local redb. The shared store only needs one fenced,
idempotent, crash-atomic publication per batch, plus server-clock leases and
fencing tokens, so the backend's clock and atomicity become hard requirements.
The reference implementation’s WATCH/MULTI design does not depend on Lua crash atomicity, which is
why the section 5.3 route stays open for Kvrocks. That route would still need
StudioFS's fences and dense versions on top.

## 7. Consequences for follow-up issues

- **Redis protocol**: specify the keyspace and the publication function following
  section 4. Hash-tag every volume's keys, declare all keys, use dense head
  plus explicit stream ids, a receipt hash and chunked checkpoints with an
  atomic manifest switch. The target is Redis OSS and Valkey only.
- **transport admission**: implement both fail-closed conditions in section 5.1:
  `noeviction` re-proven on every connection and poll cycle, and a
  same-connection `WAITAOF 1 0` pipelined after every publication. Use the
  `CONFIG` values (including `no-appendfsync-on-rewrite no`) only as a startup
  diagnostic. The connection pool must keep a publication and its `WAITAOF` on
  one connection. The publication function reports
  notification failures in its reply instead of failing. Reject `everysec` without `WAITAOF`, reject
  Kvrocks (`INFO server` reports `kvrocks_version`), and reject a non-zero
  database index on servers that do not isolate it.
- **Kvrocks**: open a separate spike only if Kvrocks support is still wanted.
  Scope it to section 5.3.

### 7.1 Transport admission as implemented

The `redis` feature of `studiofs-meta` (off by default) adds the
`redis_transport` module. It implements the rules above:

- **Endpoints.** Accepts `redis://[user[:password]@]host[:port][/db]` and
  `rediss://...?tls_ca_file=<pem>`. `tls_ca_file` is the only query
  parameter, and only on `rediss://`. TLS always validates certificates
  through the workspace `rustls` and `ring` stack. There is no insecure mode.
  Sentinel, Cluster and Unix socket endpoints are refused.
- **Admission.** Every new pooled connection runs the probe before use.
  Refused, fail closed: unknown servers (anything that does not identify as
  Redis OSS or Valkey at the required version), cluster or sentinel mode, Redis OSS below 8.0.3, and Valkey below
  8.1.3. When readable, these must hold: `appendonly yes`,
  `appendfsync always`, `no-appendfsync-on-rewrite no`, and
  `maxmemory-policy noeviction`. An unreadable `maxmemory-policy` (no
  `INFO memory` or `CONFIG GET` grant) gives read-only admission, not an error.
- **Pool.** Up to four command connections by default. Connect retries only
  transient errors (three attempts, 100 ms doubling to 2 s). Commands are
  never retried.
- **Re-proof.** `reprove_admission` re-runs the probe on the poll cycle. Any
  failed probe, a refusal or a transient error, revokes read-write, and
  durable writes then fail. The next successful probe restores it. The
  `CONFIG` persistence checks therefore run on every new connection and poll
  cycle, not only at startup; `WAITAOF` remains the per-publication proof.
- **Durable write.** The publication, a `SET` of a durability anchor key
  (`RedisPoolConfig::durability_anchor_key`) and `WAITAOF 1 0 <ms>` go out as
  one pipeline on one connection. Only `numlocal >= 1` counts as durable. The
  anchor write applies the `duplicate` rule from §5.1 to every call: a reply
  that wrote nothing on this connection is still covered, because the anchor
  lands after the original write in AOF order. A failed anchor write fails the
  call, so the pool user needs write access to that key.
- **Pub/Sub.** Subscribers use dedicated connections, outside the pool. A
  keepalive `PING` runs every 15 seconds by default. A failed `PING` returns
  a retryable unavailable error.

## 8. Evidence runs

The reference full run covers all modules and all servers: run id
`20261206T013205Z-06857d`, 397 s, 310 records (200 PASS, 69 INFO, 25 LIMIT,
12 FAIL, 4 UNSUPPORTED, 0 ERROR). It includes every probe added or corrected
after the PR #1124 reviews, including R4.7 with its 2,500 ms `WAITAOF`
timeout. Its per-record table is committed as
`docs/architecture/redis-compat-evidence/2026-12-06-full-run-summary.md`. The
R4.4, R4.7 and R4.10 figures in the matrix come from this run. Other timing
and memory figures (for example R1.7, R2.3 key counts, R8) were recorded in
earlier runs of the same day, and the committed table shows this run's values
for them. The full `results.json` stays under `target/redis-compat/` on the
evidence host.

Earlier runs from the same day agree with it on every verdict-bearing status,
except for the run-to-run differences this document names: R2.1 Redis and
Valkey `everysec`, R2.4 Kvrocks, R1.7e, and R1.6, which failed on Kvrocks in
11 of 13 runs. Timing and memory figures differ between runs: durations, PING
stalls, expiry lags (R4.4), the `WAITAOF` wait and cost, and used_memory. They
are measurements on a shared Docker VM, not limits. To reproduce:

    python3 tools/redis-compat/harness.py run

### 8.1 Valkey 9.2.1 certification run

`tools/redis-compat/servers.py` now pins Valkey to the image that the E2E
matrix and the live contract tests use:
`valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70`.
Run `20261209T113432Z-82e9ff` covered every module for Valkey only. It
produced 108 records: 71 PASS, 24 INFO, 11 LIMIT, 2 FAIL, 0 ERROR. The host
was Docker 29.10.1 on linux/amd64 (Docker Desktop on Windows, WSL2). The table
is committed as
`docs/architecture/redis-compat-evidence/2026-12-09-valkey-9.2.1-full-run-summary.md`.

Compared with the 8.1.3 records of the reference run, every verdict-bearing
status is unchanged except these:

- **R7.5 (slow-subscriber bound): FAIL in this run.** Over four runs of
  `pubsub_streams` on this host it gave 2 PASS and 2 FAIL. In both FAIL runs,
  `PUBLISH` still counted the subscriber after 20 MiB had been published and
  for the 30 s wait that followed. The subscriber then read 132–160 messages
  and the server closed its connection. The cause was not isolated. The Docker
  Desktop network path may have buffered the backlog outside the server, so
  the server would never have seen it. StudioFS does not depend on R7.5 for
  correctness: Pub/Sub only wakes a client, and replay reads the stream (R7.3).
  What R7.5 protects is server memory when a subscriber stalls. Re-check it on
  a Linux host before relying on the default
  `client-output-buffer-limit pubsub` to cap that memory.
- **R2.3 (kill during a long script): LIMIT, inconclusive.** No kill landed
  while the script was in flight. All three trials stayed atomic. Crash
  atomicity is still shown by R1.5e-crash and R3.2, whose kills did land
  mid-script, with no partial state after restart.
- R2.1 `volatile` FAIL (no AOF, everything lost) is expected. It is why
  admission refuses `appendonly no`. R2.1 passed on `aof-always` with 0 of
  1,000 acknowledged batches lost. R2.2 showed one `fdatasync` per
  acknowledged write.
- Valkey 9 reports `server_mode` instead of `redis_mode`. The transport reads
  both (`redis_transport/probe.rs`).
