# Microsoft Garnet 2.2.14, EloqKV 1.3.8 and EloqData Lavik 0.3.2: feasibility evidence

Status: spike result, 2026-12-06. Companion to
`redis-compatible-backend-feasibility.md`, which holds the Redis OSS
and Valkey baseline and the shared-metadata primitives this report is scored
against. Input to Redis protocol and transport admission scope.

## 1. Verdict

**NO-GO for Microsoft Garnet 2.2.14. NO-GO for EloqKV 1.3.8. NO-GO for EloqData
Lavik 0.3.2.** None of the three may back StudioFS shared metadata, and none
should be admitted by the transport (section 4.4). These results do not
change any server qualification verdict.

- **Microsoft Garnet 2.2.14** (unsupported for StudioFS shared metadata):
  - Fails crash atomicity under a mid-script `SIGKILL`, even with
    `--lua-transaction-mode`, declared keys, and
    `--aof-commit-wait --aof-commit-freq 0`. `R1.5e-crash` FAIL (2/2 kills:
    `head` and `events` persisted, receipt, ACL and trash writes absent).
    `R3.2` FAIL (2/2: marker persisted, completion counter absent). `R2.3`
    FAIL (3/3 in-flight kills: 10,000 keys persisted, `head=0`).
  - `--lua-transaction-mode` isolates readers (`R3.3` PASS) and makes
    concurrent CAS races exclusive (`R1.5e-concurrency` PASS). It does not make
    a killed script atomic. Without the flag, `R1.5e-concurrency` FAIL (exactly-one-winner
    check), `R3.3` FAIL (dirty read), and `R1.5e-crash`
    FAIL (dirty read, partial state, 2/2).
  - Commit durability is through `COMMITAOF`, not per-write `fsync`. With
    `--aof-commit-wait`, `R2.1` lost 0/1000 ACKed batches under `SIGKILL`
    (1000/1000 lost in the `aof-async-tx` control). `R2.2` counted 0
    fsync-family syscalls over 300 ACKed writes. The AOF file is opened with
    `0140002` (`O_RDWR | O_LARGEFILE | O_DIRECT`, no `O_DSYNC` or `O_SYNC`).
    Power-loss durability is therefore not evidenced.
  - Silent eviction in RAM-only mode. `R1.9-ram-fill` FAIL: all 1,024 `SET`
    calls returned `OK` under `-m 32m`, and 915 keys were gone afterwards.
  - Fail-closed verification is impossible at connect time. `WAITAOF` is
    unknown (`R4.7` UNSUPPORTED). `lua-transaction-mode` and
    `maxmemory-policy` are absent from `CONFIG GET` and `INFO` (`R4.9-garnet-verify`
    LIMIT, `R8.6` UNSUPPORTED). Restricted ACL users get `NOPERM` on
    `CONFIG GET`, `INFO persistence`, `INFO memory` and `DEBUG` (`R4.6` LIMIT).
  - Low-RAM envelope. At a 512 MiB cgroup, `aof-wait-tier` failed every large
    step (`R8.4` FAIL). At 700 MiB, a 64 MiB value passed, but a 256 MiB value
    (single or chunked) and the 1.5 GiB chunked dataset failed with
    `ConnectionClosed` while the container was still running.
  - Non-atomic bare `MSET` (`R1.8-mset`: 405/809 torn reads; the
    `MULTI/MSET/EXEC` control passed). Missing Streams (`R7.7`), missing
    `FUNCTION`/`FCALL` (`R1.7d`), missing `#!lua` shebang (`R1.9-tier-spill-shebang`,
    compilation error), missing slow-subscriber bound (`R7.5`), missing keyspace
    notifications (`R7.6`).
- **EloqKV 1.3.8** (unsupported for StudioFS shared metadata):
  - **Positive architectural results** (recorded transparently):
    - Genuine `fsync` per ACKed write in `wal` mode. `R2.2`: 300 `fsync`
      calls for 300 ACKed writes (1.00 per write). `R2.1`: 0/1000 lost in
      `wal`, against 1000/1000 lost in the `nowal` control.
    - Genuine Lua mid-script crash atomicity in the updated rerun
      `20261206T124959Z-1b1090`. `R3.2` PASS (2/2 kills landed mid-script,
      no partial state). `R1.5e-crash` PASS (2/2 confirmed in-flight kills, no
      dirty read, no state change). `R3.3` PASS (no dirty read; other
      clients blocked). `R2.3` PASS (2 of 3 trials in flight, every trial
      atomic).
    - Genuine native transaction rollback and crash isolation. `R1.2-acid`
      PASS (`ROLLBACK` restores the snapshot). `R1.5e-acid-crash` PASS
      (`BEGIN` plus 5,001 writes killed before `COMMIT` leaves 0 keys; killed
      after `COMMIT` leaves all 5,001). `R3.5` PASS (uncommitted writes
      invisible and absent after restart).
    - Disk tiering without silent eviction. `R1.9-eloq-fill` PASS (100 MiB
      written under `node_memory_limit_mb=64`, every key read back).
    - 2 GiB envelope. `R8.5` PASS (1 GiB written and fully read back;
      container `MemUsage` 1.46 GiB).
  - **Decisive NO-GO blockers**:
    1. **No `TIME` inside Lua.** `R4.1`, `R4.2`, `R4.4` and `R4.8` FAIL
       (`ERR Unknown Redis command called from script`). Server-clock leases
       and fencing tokens cannot be enforced inside atomic publication scripts.
       The harness passes the client clock in `ARGV` instead (`R1.5a-time`
       INFO), which the design does not accept.
    2. **An expired key read through `EVAL` hangs the connection.** `R4.3`
       FAIL: `EVAL "return redis.call('GET', KEYS[1])"` on an expired key ran
       until the client's `TimeoutError`, and the connection stayed blocked.
       The committed summary holds no other expired-key read result (the
       `DBSIZE` row covers only persistent keys). The requester's live check
       also saw `EXISTS`, `TTL`, `PTTL`, `KEYS`, `SCAN` and `GET` handle
       expired keys without error, and `DBSIZE` counted 202 expired keys as
       Redis/Valkey do. Those live observations are not in a committed
       summary.
    3. **Native `BEGIN`/`COMMIT` does not abort on intermediate failures.**
       `R1.1-acid` (a `WRONGTYPE` inside the transaction): the failed command
       was not rolled back and `COMMIT` returned `OK`. `R1.3-acid` FAIL in
       `20261206T124959Z-1b1090`: 50 rounds of two racers, `HSET` and `SET`
       hit write-write conflicts, `final rev=50` but `receipts=32 (expected
       50)`. A `SET rev` committed without its `HSET rcpt`. The earlier
       rerun `20261206T124226Z-89799f` recorded this probe as PASS with
       `receipts=41` because its check did not assert on write errors. The
       `124959Z` rerun added that assertion, so the FAIL there is the
       authoritative result.
    4. **Fail-closed verification gaps.** No `WAITAOF` (`R4.7` UNSUPPORTED).
       No `ACL` (`R4.6` UNSUPPORTED). No visible `maxmemory-policy` (`R8.6`
       UNSUPPORTED, `R4.9-eloqkv-verify` LIMIT). The WAL setting itself is
       visible at connect time (`persistence.enable_wal` `on` or `off`,
       `R4.9-eloqkv-verify` PASS). The requester reports that the shipped
       `eloqkv.ini` defaults to `enable_wal = off`. That template is rendered
       inside the image by `tools/redis-compat/docker/eloqkv-entrypoint.sh`,
       and the committed evidence does not confirm the default. The harness
       always sets the flag explicitly. With WAL off, `nowal` lost 1000/1000
       ACKed batches on `SIGKILL` (`R2.1`).
    5. **1 GiB low-RAM envelope.** `R8.4` `wal-lowram`: at 700 MiB, the
       64 MiB single value was OOM-killed (exit 137). The 256 MiB chunked
       write passed (256/256 chunks). The 1.5 GiB chunked write was
       OOM-killed at 184/1536 chunks. At 512 MiB, all four steps were
       OOM-killed (exit 137), the last at 256/1536 chunks.
    6. **Missing primitives and limits.** No Streams (`R7.7` UNSUPPORTED). No
       `FUNCTION`/`FCALL` (`R1.7d`). No slow-subscriber bound (`R7.5`
       UNSUPPORTED: the parameter is rejected and the subscriber is not
       dropped). No keyspace notifications (`R7.6`). A 256 MiB single-value
       hard limit (`R8.2` FAIL: `max object size limit of 256 MB exceeded`).
       The requester also reports a publisher stall under `R7.5`. The
       committed run instead shows 320 x 64 KiB published in 0.32 s with
       516 wait-probe messages, so no stall is recorded for EloqKV. Garnet's
       `R7.5` run is the one that stalled (63 x 64 KiB in 10.6 s).
    7. **Distribution.** The requester reports that Docker Hub
       `eloqdata/eloqkv` tags `1.3.3` to `1.3.6` (`latest`) crash on missing
       `libabsl_*`, that `1.3.2` aborts on missing `bin/host_manager`, and
       that `1.3.7` and `1.3.8` were never pushed. The Dockerfile records the
       `1.3.2` to `1.3.6` startup failures. The harness therefore builds the
       image from the release tarball (section 2). The requester also reports
       that `--enable_io_uring=true` crashes under Docker's default seccomp
       profile. The harness pins `--enable_io_uring=false`.
    8. **Licensing boundary.** Upstream is dual GPLv2 / AGPLv3. See section 5.
- **EloqData Lavik 0.3.2** (unsupported for StudioFS shared metadata; upstream
  licence Apache-2.0):
  - **Comparison.** Against Garnet, Lavik passes the crash-atomicity rows that
    Garnet fails (`R1.5e-crash`, `R3.2`, `R2.3`). Against EloqKV, Lavik matches
    the crash-atomicity and declared-key publication rows, but it lacks
    EloqKV's per-write fsync (`R2.2`). Lavik is NO-GO on the rows it runs.
  - **Strong passes**:
    - Crash-atomic declared-key scripts under confirmed mid-script `SIGKILL`.
      `R1.5e-crash` PASS (2/2 in-flight kills, reported `BUSY`, no state
      change after restart). `R3.2` PASS (2/2 kills landed mid-script, no
      partial state). `R3.3` PASS (2/2, other clients blocked, no dirty read).
      `R2.3` PASS (3/3 in-flight kills, `head=0 keys=0`). `R3.1-declared` PASS
      (2000/2000 scripts, no duplicate versions). `R1.5e-fences` PASS (10/10
      fences, zero writes on each refusal). `R1.5e-concurrency` PASS (800/800
      end-to-end publications, 50/50 CAS rounds with exactly one winner).
      `R1.3` (`WATCH`) PASS. `R2.4` PASS (10/10 exactly-once, first attempt
      applied 5 and did not apply 5).
    - Acknowledged-write loss. `R2.1`: 0/1000 lost ACKed batches over 5
      `SIGKILL` rounds on `direct` (`--record-crc --flush-max-ms=1`) and on
      `direct-default` (upstream 100 ms flush, no CRC).
    - Full Streams: `R7.7a`–`d` PASS and `R7.9` PASS (the stream and the sorted
      set both survive `SIGKILL`). `FUNCTION LOAD`/`FCALL` persistence
      (`R1.7d`) PASS. `SELECT 1` isolation (`R4.5`) PASS. Expired keys are
      absent on the read paths `EXISTS`, `TTL`, `PTTL`, `KEYS`, `SCAN`, `GET`
      and `EVAL` (`R4.3`), with no hang.
    - `INFO memory` reports `maxmemory_policy:noeviction` (`R8.6`). `CONFIG GET`
      does not expose it. `R4.9-lavik-verify` PASS for the eviction policy.
    - Fail-closed OOM refusal with zero writes: `R1.9-lavik-fill` PASS (refused at
      key 0, `noeviction`), `R1.9-lavik-over-eval` PASS, and
      `R1.9-lavik-over-fcall` PASS.
    - Memory envelope. `R8.4` PASS: 1.5 GiB written as 1,536 x 1 MiB keys in
      8.41 s under a 512 MiB cgroup (container `MemUsage` 323 MiB) and in 8.47 s
      under 700 MiB (322.2 MiB). The 64 and 256 MiB single values were refused
      with `ERR client request buffers exceed the memory limit` and did not
      OOM-kill the container. `R8.5` PASS: 1 GiB written under a 2 GiB cgroup
      (`MemUsage` 303 MiB), and all 1024 values read back and hash-checked.
      Under the same 512 MiB cgroup, EloqKV's `wal-lowram` profile was
      OOM-killed (section 1, EloqKV item 5). The two configurations differ, so
      this is a comparison of the envelope only.
    - Licence Apache-2.0 (section 5).
  - **Decisive NO-GO blockers**:
    1. **No `TIME` anywhere.** Bare `TIME` is unknown (`R4.1` UNSUPPORTED), and
       `redis.call('TIME')` inside Lua fails (`R4.1` FAIL; `R4.2`, `R4.4` and
       `R4.8` aborted at `TIME`). Server-clock leases and fencing tokens cannot
       run inside a script.
    2. **No synchronous `fsync` fence for power loss.** `R2.2` observed 0
       `fsync`, `fdatasync` or `sync_file_range` calls over 300 ACKed writes
       (`io_uring_enter` 120,469 on `direct`, 47,226 on `direct-default`).
       The upstream README states: "A successful write is not a synchronous
       `fsync` fence" (`eloqdata/lavik` `README.md`, line 328). EloqKV passes
       this row and Lavik does not.
    3. **No runtime durability confirmation and no ACL.** No `WAITAOF` (`R4.7`
       UNSUPPORTED). No `ACL` (`R4.6` UNSUPPORTED). `--record-crc` and
       `--flush-max-ms` are not visible through `CONFIG GET` or `INFO`
       (`R4.9-lavik-verify` LIMIT: `direct` and `direct-default` are
       indistinguishable at connect time).
  - **Additional gaps** (not decisive alone):
    - `PUBLISH` is not allowed inside a script (`R7.2` UNSUPPORTED). In
      `R1.5e-success`, every side effect was applied, but the reply was
      `notify-failed:ERR command is not allowed from script`, so the
      notification was not sent.
    - `XREAD BLOCK` returned at once with nil (`R7.7e` FAIL: 1.4 ms after
      `XADD`, not blocked).
    - No `client-output-buffer-limit` (`R7.5` UNSUPPORTED: the parameter is
      rejected). The subscriber is not dropped.
    - No keyspace notifications (`R7.6` UNSUPPORTED).
    - No `#!lua` shebang (`R1.9-lavik-over-shebang` FAIL: `Error compiling
      script`).
    - Undeclared keys are rejected (`ERR Script attempted to access an
      undeclared key`). This is safe for StudioFS's declared-key design, and
      the rejection left zero writes. It also made several harness probes fail
      (section 7.2).
    - Requires `seccomp=unconfined` under Docker for `io_uring` (section 7.4).

## 2. Harness and pinned servers

The harness is `tools/redis-compat/` (Python stdlib, Docker). Every result is
recorded as `PASS`, `FAIL`, `LIMIT`, `INFO`, `UNSUPPORTED` or `ERROR`. Each run
writes `target/redis-compat/<run-id>/results.json` and `summary.md`. Committed
summaries live in `docs/architecture/redis-compat-evidence/`.

| Server | Image or artifact (pinned in `tools/redis-compat/servers.py`) | Profiles (harness flags) |
| --- | --- | --- |
| Microsoft Garnet 2.2.14 | `ghcr.io/microsoft/garnet:2.2.14@sha256:9ea4c7f3…efc4ed` (multi-arch index digest) | `aof-wait-tx`: `--aof --aof-commit-wait --aof-commit-freq 0 --checkpointdir /data --lua --lua-transaction-mode`. `aof-wait-notx`: the same without `--lua-transaction-mode`. `aof-async-tx`: `--aof --aof-commit-freq 1000 --lua --lua-transaction-mode`, no commit wait. `aof-wait-tier`: `--storage-tier --logdir /data/log --checkpointdir /data/ckpt -m 256m -i 64m --aof-memory 64m`, plus the `aof-wait-tx` flags. Every start also passes `--bind 0.0.0.0 --port 6379 --recover`. |
| EloqKV 1.3.8 | `sfs1166-eloqkv:1.3.8-ubuntu24-amd64`, built locally from `tools/redis-compat/docker/eloqkv.Dockerfile` over the official release tarball | `wal`: `--enable_wal=true --enable_io_uring=false --core_number=2 --node_memory_limit_mb=512`. `nowal`: `--enable_wal=false`, otherwise identical. `wal-lowram`: `--node_memory_limit_mb=384`. `wal-2g`: `--node_memory_limit_mb=1200`. |
| EloqData Lavik 0.3.2 | `sfs1166-lavik:0.3.2-ubuntu24-amd64`, built locally from `tools/redis-compat/docker/lavik.Dockerfile` over the official release tarball, run with `--security-opt seccomp=unconfined` | `direct`: `--data-size-mb=1024 --threads=2 --record-crc --flush-max-ms=1`. `direct-default`: `--data-size-mb=1024 --threads=2` (upstream 100 ms flush, no CRC). `direct-lowram`: `--data-size-mb=3072 --threads=2 --max-memory=384mb --record-crc --flush-max-ms=1`, run in 512 MiB and 700 MiB cgroups. `direct-2g`: `--data-size-mb=3072 --threads=2 --max-memory=1500mb --record-crc --flush-max-ms=1`, run in a 2 GiB cgroup. |

Pinned build inputs:

- **Garnet**: the tag and digest above. `servers.py` documents that the digests
  were resolved on 2026-12-06 from the linux/arm64 index entries. The evidence
  host is linux/amd64 and runs under the same index digest.
- **EloqKV base image**: `ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391`.
- **EloqKV tarball**: `https://github.com/eloqdata/eloqkv/releases/download/1.3.8/eloqkv-1.3.8-rocksdb-ubuntu24-amd64.tar.gz`,
  verified by SHA-256 `5efa93fe78b3701a990eff7b55b85225467edff5146cd9c7414e4271fe74e857`
  (`sha256sum -c` fails the build on mismatch). The Dockerfile stores no
  EloqKV binary or source. The harness builds the image when it is missing.
- **Lavik base image**: the same `ubuntu:24.04` digest as EloqKV.
- **Lavik tarball**: `https://github.com/eloqdata/lavik/releases/download/v0.3.2/lavik-v0.3.2-linux-x86_64-minimal.tar.gz`,
  verified by SHA-256 `1c7d8ffcb1c048199882536465b6f6a5eff2c05787441023de0a4576351f39a0`
  (`sha256sum -c` fails the build on mismatch). The value matches the GitHub
  release asset digest for that file. The Dockerfile stores no Lavik binary or
  source, and the minimal build needs only kernel TCP and io_uring.
- **Host**: Docker 29.9.3, linux/amd64 (the header of each committed summary).
  The CPU count and host RAM were not recorded in the committed summaries.
  Every memory figure in section 3 is bounded by the per-profile cgroup limit
  shown in the matrix, not by the host.

Reproducibility notes:

- The OOM probe variants `ram-32m`, `tier-32m` (Garnet), `wal-64mb` (EloqKV),
  and `oom-280m` (Lavik) are derived dynamically inside
  `tools/redis-compat/probes/oom.py` via `dataclasses.replace` over the base
  specs in `tools/redis-compat/servers.py`.
- The EloqKV 1.3.8 and Lavik 0.3.2 Dockerfiles live in
  `tools/redis-compat/docker/` and pin both the `ubuntu:24.04` base digest and
  the upstream GitHub release tarball SHA-256 (`ensure_image` builds them
  automatically when absent).
- The host was Docker 29.8.2 on linux/arm64 (Docker Desktop, 10 CPU,
  8 GiB). These runs used Docker 29.9.3 on linux/amd64. The PING stalls and
  memory figures are measurements on a shared VM. They are not limits.

## 3. Compatibility matrix

Each row gives the probe name from the harness, then the result on each server.
The durable profiles are `aof-wait-tx` for Garnet, `wal` for EloqKV and `direct`
for Lavik, unless a cell says otherwise. Counts are per `summary.md`. The
`aof-wait-notx`, `aof-async-tx`, `nowal` and `direct-default` profiles are
negative or control profiles.

Evidence sources:

- **G**: `20261206T122142Z-87e205` (Garnet full run,
  `2026-12-06-garnet-full-run-summary.md`).
- **E**: `20261206T123121Z-cb3667` (EloqKV full run,
  `2026-12-06-eloqkv-full-run-summary.md`).
- **E2**: `20261206T124959Z-1b1090` (EloqKV updated `atomicity` +
  `script_isolation` rerun, the authoritative rerun for the rows it covers).
  Where E and E2 differ, E2 is used and E is noted.
- **L**: the Lavik cells come from the merged table
  `2026-12-06-lavik-full-run-summary.md`. Each row there is taken from the
  rerun `20261206T131216Z-7309f6` (34 rows, `durability`, `script_isolation`,
  `atomicity`) where it covers the probe, and otherwise from the base run
  `20261206T130201Z-87e5f4` (66 rows). Section 7.1 gives the detail.

| Req | Probe | Garnet 2.2.14 | EloqKV 1.3.8 | Lavik 0.3.2 |
| --- | --- | --- | --- | --- |
| R0 | pinned server boot | PASS, version 2.2.14 in all four profiles | PASS, version 1.3.8 in all four profiles | PASS, version 0.3.2 in all four profiles |
| R1.1 | `MULTI/EXEC` with a runtime error | INFO: no rollback, both `SET`s applied | INFO: no rollback | INFO: no rollback, both `SET`s applied |
| R1.1-acid | native `BEGIN`/`COMMIT` with a runtime error | n/a (not in G) | INFO: `COMMIT` returned `OK`, both writes committed | n/a (no native `BEGIN`) |
| R1.2 | `MULTI/EXEC` with a queue-time error | INFO: `EXECABORT`, nothing applied | INFO: same | INFO: `EXECABORT`, nothing applied |
| R1.2-acid | native `BEGIN`/`ROLLBACK` | n/a | PASS: snapshot restored | n/a |
| R1.3 | `WATCH` conflict | PASS | PASS | PASS |
| R1.3-acid | 50 rounds x 2 native-transaction racers, `HSET` in the transaction | n/a | **FAIL** (E2): `final rev=50`, `receipts=32 (expected 50)`, write-write conflicts on `HSET` and `SET`, `COMMIT` still applied the surviving writes. (E: PASS with `receipts=34`, pre-assertion. 124226Z: PASS with `receipts=41`) | n/a |
| R1.4 | Lua runtime error after a write | LIMIT: the write persisted (no rollback) | LIMIT: a runtime error rolled back the write, an `error_reply` did not | LIMIT: the write persisted after a runtime error and after an `error_reply` (no rollback; scripts must validate before writing) |
| R1.5a | fenced publication, success | PASS | PASS | FAIL (harness): `undeclared key` error; not a server verdict (section 7.2) |
| R1.5b | fenced publication, six refusals with zero writes | PASS | PASS | FAIL (harness): refusals were `undeclared key` errors, zero writes held; not a server verdict (section 7.2) |
| R1.5c | duplicate receipt | PASS (`duplicate`, zero new writes) | PASS | FAIL (harness): `undeclared key` on the first publication; zero new writes |
| R1.5d | 259 binary events, exact round-trip | PASS | PASS | FAIL: round trip not exact (`mismatches=[]`; cause not isolated in the summary) |
| R1.5e-success | end-to-end publication, 14 declared keys | PASS (`[ok, 1, notified]`, all side effects) | PASS | FAIL: all side effects applied, reply `notify-failed:ERR command is not allowed from script` (`PUBLISH` in script) |
| R1.5e-fences | each fence of the end-to-end script, 10 checks | PASS | PASS | PASS (10/10, zero writes on each refusal) |
| R1.5e-concurrency | 4 x 200 publications and 50 CAS contention rounds | PASS (`aof-wait-tx`); FAIL in `aof-wait-notx` (exactly-one-winner check failed, `losers=2`) | PASS | PASS: 800/800 publications; 50 contention rounds, exactly one winner per round |
| R1.5e-crash | `SIGKILL` provably during the end-to-end script | **FAIL**: `aof-wait-tx` 2/2 partial (`head` and `events` persisted, no receipt, ACL or trash); `aof-wait-notx` FAIL 2/2 (dirty read, partial) | **PASS** (E2): 2/2 confirmed in-flight kills, no dirty read, no state change. (E: LIMIT, one trial not confirmed in flight) | PASS: 2/2 in-flight kills (`BUSY`), no state change after restart |
| R1.5e-acid-crash | `BEGIN` plus 5,001 writes, `SIGKILL` before and after `COMMIT` | n/a | PASS: 0 keys survive before `COMMIT`, 5,001 after; never partial | n/a |
| R1.5e-notify-acl | publication by a user with no channel permission | LIMIT: denial path not exercised, hazard not reproduced | not applicable (no ACL) | INFO: not applicable (no ACL) |
| R1.6 | 2 x 300 concurrent publications | PASS, 600/600, dense versions | PASS, 600/600, dense versions | FAIL (harness): 0/600 publications ok (`undeclared key`); not a server verdict |
| R1.7a | 2,000 declared keys in one script | PASS (2000 keys, 0.369 s) | PASS (2000 keys, 0.014 s) | PASS (2000 keys, 0.076 s) |
| R1.7b | 8 and 64 MiB `ARGV` | PASS | PASS | PASS (8 MiB and 64 MiB, `SET` plus `STRLEN`) |
| R1.7c | `EVALSHA` after `SIGKILL` and restart | NOSCRIPT: script cache not durable | NOSCRIPT: script cache not durable | INFO: NOSCRIPT after SIGKILL and restart (cache not durable) |
| R1.7d | `FUNCTION LOAD`/`FCALL` | UNSUPPORTED | UNSUPPORTED | PASS: `FCALL` returns the same value after SIGKILL and restart |
| R1.7e | long script vs concurrent `PING` | LIMIT: inconclusive in 3 attempts | LIMIT: inconclusive in 3 attempts | LIMIT: inconclusive in 3 attempts |
| R1.8-mset | bare `MSET` vs single-`EVAL` reads | INFO: **405/809 torn reads** (`aof-wait-tx`); 4/634 (`aof-wait-notx`) | INFO: 0 torn reads in 524 (E) and 494 (124226Z). Not proof of atomicity | INFO: 0/402 torn reads in this run. Not proof of atomicity |
| R1.8-mset-control | `MULTI/MSET/EXEC` writer | PASS (`aof-wait-tx`); FAIL in `aof-wait-notx` (22 torn reads, control broken) | PASS | PASS |
| R1.9-fcall | `FUNCTION` persistence / shebang | UNSUPPORTED (no `FUNCTION`) | UNSUPPORTED (no `FUNCTION`) | PASS: over-limit `FCALL` refused with `OOM`, zero writes |
| R1.9-shebang | `#!lua` shebang script, spill tier | UNSUPPORTED: compile error on `#` | not run | FAIL: `Error compiling script` on `#` |
| R1.9-ram-fill | RAM-only, no tier, `-m 32m` | **FAIL**: silent eviction, 915 of 1,024 keys gone, all `SET`s returned `OK` | n/a (no equivalent profile; see R1.9-eloq-fill) | PASS (fail-closed): `OOM` refusal at key 0 under `noeviction`; no silent eviction |
| R1.9-tier-fill | tiered, `-m 32m`, 64 MiB of 256 KiB values | PASS, all keys read back | see R1.9-eloq-fill | n/a |
| R1.9-tier-spill-eval | publication spilled to tier, `EVAL` | PASS (applied, 3/3 events) | PASS | n/a |
| R1.9-eloq-fill | 100 MiB against `node_memory_limit_mb=64` | n/a | PASS: disk-tiered, not evicted | n/a |
| R1.9-over-eval | publication at the memory limit, `EVAL` | n/a | n/a | PASS: refused with `OOM`, zero writes (`head=0`, events 0/3) |
| R2.1 | commit wait vs async, 5 x 200 `SIGKILL` after last ACK | PASS: 0/1000 lost (`aof-wait-tx`). **FAIL**: 1000/1000 lost (`aof-async-tx` control) | PASS: 0/1000 lost (`wal`). **FAIL**: 1000/1000 lost (`nowal` control) | PASS: 0/1000 lost (`direct`); PASS: 0/1000 lost (`direct-default`, no CRC) |
| R2.2 | `fsync`-family syscalls per ACKed write | 0.00 per write (`fsync`, `fdatasync`, `sync_file_range` and `io_uring_enter` all 0). AOF opened `O_DIRECT` (`0140002`) | **1.00 per write** (300 `fsync`). `nowal`: 0.00 | INFO: **0.00 per write** (0 `fsync`, `fdatasync`, `sync_file_range`; `io_uring_enter` 120,469 on `direct`, 47,226 on `direct-default`). No power-loss fence |
| R2.3 | `SIGKILL` during a 10,000-key script | **FAIL**: 3/3 in flight, 10,000 keys persisted, `head=0` | PASS: trial 1 completed (`head=1`, 20,000 keys, atomic); trials 2 and 3 killed in flight (`head=0`, 0 keys) | PASS: 3/3 in flight, `head=0 keys=0` in every trial |
| R2.4 | lost reply or request, retry with the same receipt | PASS, 10/10 exactly-once | PASS, 10/10 exactly-once | PASS: 10/10 exactly-once (first attempt applied 5, not applied 5) |
| R3.1 (declared) | 4 x 500 concurrent scripts, keys in `KEYS` | PASS (`aof-wait-tx`); PASS (`aof-wait-notx`) | PASS | PASS: 2000/2000, no duplicate versions |
| R3.1 (undeclared) | same, keys not declared | **FAIL** (`aof-wait-tx`: `receipts=1998` of 2,000); PASS (`aof-wait-notx`) | PASS | FAIL (safe): all 2000 refused with `undeclared key`, zero writes (section 7.2) |
| R3.2 | `SIGKILL` while a script provably runs | **FAIL**: 2/2 partial in both `aof-wait-tx` and `aof-wait-notx` | **PASS** (E2): 2/2 mid-script, no partial state. (E: LIMIT, 0/2 kills landed) | PASS: 2/2 kills mid-script, no partial state |
| R3.3 | another client reads during a running script | PASS in `aof-wait-tx` (blocked, no dirty read). **FAIL** in `aof-wait-notx` (dirty read) | **PASS** (E2): no dirty read, other clients blocked. (E: LIMIT, inconclusive) | PASS: 2/2, no dirty read, other clients blocked |
| R3.4 | 1.5 M-command `EXEC` visibility | LIMIT: timed out after 120 s; 332 polls, torn 0 | LIMIT: timed out after 120 s; 65,644 polls (E2), torn 0 | LIMIT: timed out after 120 s; 0 polls, torn 0 |
| R3.5 | uncommitted write visibility | not run | PASS: invisible to others, absent after restart | not run |
| R4.1 | `TIME` inside a writing script | PASS: the script's `TIME` was written and returned. Its offset from the client midpoint was -714.5 ms (EVAL round trip 160.4 ms), so the server clock is not proven to match the client | **FAIL**: `ERR Unknown Redis command called from script` | UNSUPPORTED (bare `TIME`: unknown command). **FAIL** in Lua: `ERR Unknown Redis command called from script: TIME` |
| R4.2 | server-clock lease and fencing tokens | PASS: tokens 1, 2, 3; stale renew and publish refused; takeover 47 ms after expiry | **FAIL**: aborted at `TIME` | FAIL: aborted at `TIME` |
| R4.3 | expired keys on read paths | PASS: `EXISTS`, `TTL`, `PTTL`, `KEYS`, `SCAN`, `GET` and `EVAL GET` all return absent; `DBSIZE` 252 before expiry, 50 after | **FAIL**: `EVAL redis.call('GET')` on an expired key hangs (`TimeoutError`). `DBSIZE` PASS for persistent keys only | PASS for `EXISTS`, `TTL`, `PTTL`, `KEYS`, `SCAN`, `GET` and `EVAL GET`, all absent, no hang. LIMIT for `DBSIZE` and `INFO keyspace`: 250 counted after expiry, 50 live (200 stale counted) |
| R4.4 | `PEXPIRE 1000` precision | PASS: 10/10, first absent 0.4 to 13.2 ms after accept + 1000 ms | **FAIL**: aborted at `TIME` | FAIL: aborted at `TIME` |
| R4.5 | `SELECT 1` isolation | PASS: isolated | PASS: isolated | PASS: isolated |
| R4.6 | capability checks as restricted users | LIMIT: `NOPERM` for `CONFIG GET`, `INFO persistence`, `INFO memory`, `DEBUG` (`app` and `ro` users). `ACL SETUSER &*` rejected | UNSUPPORTED: `ACL` unknown | UNSUPPORTED: `ACL` unknown |
| R4.7 | `WAITAOF 1 0 <ms>` after a write | UNSUPPORTED (unknown command). Garnet's barrier is `COMMITAOF`: `SET`, `COMMITAOF`, then `SIGKILL` keeps the key | UNSUPPORTED (unknown command) | UNSUPPORTED (unknown command) |
| R4.8 | shared/exclusive lock lease with generation | PASS (gen 0 to 4, excl granted 435 ms after shared expiry) | **FAIL**: aborted at `TIME` | FAIL: aborted at `TIME` |
| R4.9 | AOF and WAL settings visible at connect time | PASS: `aof-commit-wait` and `aof-commit-freq` visible. LIMIT: `lua-transaction-mode` and `maxmemory-policy` not visible | PASS: `persistence.enable_wal` visible (`on`/`off`). LIMIT: eviction policy not visible | PASS for the eviction policy (`memory.maxmemory_policy` `noeviction` in `INFO`). LIMIT for CRC and flush settings: `direct` and `direct-default` indistinguishable |
| R4.10 | same-connection durable barrier | PASS: `COMMITAOF` returns `AOF file committed` (+0.5 ms over `SET`); committed key `v1` survives `SIGKILL`; the key written without `COMMITAOF` also read back `v2` in `aof-wait-tx`. The `aof-async-tx` control read `None` for that key | not run | not run |
| R7.1 | 100 binary Pub/Sub messages | PASS | PASS | PASS: 100/100, order and bytes exact |
| R7.2 | `PUBLISH` inside a writing script | PASS: delivered after the write. INFO: a raising script keeps its writes (no rollback) | PASS. INFO: the same | UNSUPPORTED: `PUBLISH` rejected inside `EVAL` |
| R7.3 | messages while disconnected | INFO: lost, not replayed | INFO: lost, not replayed | INFO: lost, not replayed |
| R7.4 | subscriber sees `SIGKILL` / `SIGTERM` | PASS: `ConnectionClosed` immediately; resubscribe works | PASS: same | PASS: subscriber sees the close at once; resubscribe works after `SIGKILL` and after `SIGTERM` |
| R7.5 | slow-subscriber bound | UNSUPPORTED: parameter rejected. 63 x 64 KiB took 10.6 s to publish; subscriber not dropped | UNSUPPORTED: parameter rejected. 320 x 64 KiB published in 0.32 s; subscriber not dropped | UNSUPPORTED: parameter rejected. 320 x 64 KiB published in 0.59 s; subscriber not dropped |
| R7.6 | keyspace notifications | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED (`notify-keyspace-events` rejected) |
| R7.7 | Streams (`XADD`, `XLEN`, `XTRIM`, `XREAD BLOCK`) | UNSUPPORTED | UNSUPPORTED | PASS for `XRANGE`, monotonic-ID rejection, `XLEN` and `XTRIM` (R7.7a–d). **FAIL** for `XREAD BLOCK` (R7.7e): returned nil at once |
| R7.8 | sorted-set log alternative | PASS | PASS | PASS |
| R7.9 | stream and sorted set after `SIGKILL` | Stream UNSUPPORTED. Sorted set PASS (91 to 91) | Stream UNSUPPORTED. Sorted set PASS (91 to 91) | PASS: stream 92 to 92 and sorted set 91 to 91, digests equal after `SIGKILL` |
| R8.1 | `proto-max-bulk-len` exposed | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED (parameter not exposed) |
| R8.2 | single value, 1 to 256 MiB | PASS through 256 MiB (SET 1.78 s) | PASS through 64 MiB. **FAIL** at 256 MiB: `max object size limit of 256 MB exceeded` | PASS through 256 MiB (`direct`: SET 2.20 s, GET 5.39 s, SHA-256 match) |
| R8.3 | 64 and 256 MiB as 1 MiB chunks | PASS | PASS | PASS (64 and 256 MiB as 1 MiB keys) |
| R8.4 | 1 GiB-class VPS, low-RAM cgroups | `aof-wait-tier` at 700 MiB: 64 MiB PASS; 256 MiB single FAIL; 256 MiB chunked FAIL at 104/256; 1.5 GiB chunked FAIL at 0/1536 (`ConnectionClosed`, container still running). At 512 MiB: all four steps FAIL | `wal-lowram` at 700 MiB: 64 MiB single **OOM-killed** (137); 256 MiB single LIMIT (object-size limit); 256 MiB chunked PASS (256/256); 1.5 GiB chunked **OOM-killed** at 184/1536. At 512 MiB: all four steps **OOM-killed** (137) | `direct-lowram` at 700 MiB and 512 MiB: 64 and 256 MiB single values LIMIT (`ERR client request buffers exceed the memory limit`, container running); 256 MiB chunked PASS; 1.5 GiB chunked (1,536 x 1 MiB) PASS: 8.47 s at 700 MiB (`MemUsage` 322.2 MiB), 8.41 s at 512 MiB (323 MiB) |
| R8.5 | 2 GiB, 1 GiB written and read back | PASS: write 7.81 s, read back 1024/1024 hash-checked, peak 530 MiB | PASS: write 15.85 s, read back 1024/1024 hash-checked, `MemUsage` 1.46 GiB | PASS (`direct-2g`, 2 GiB cap): 1 GiB written in 5.75 s; read back in 16.53 s, all 1024 values hash-checked; `MemUsage` 303 MiB |
| R8.6 | `maxmemory-policy` and `maxmemory` visible | UNSUPPORTED (both absent from `CONFIG GET` and `INFO memory`) | UNSUPPORTED (same) | INFO: `CONFIG GET` does not expose the policy; `INFO memory` reports `maxmemory_policy:noeviction` |
| R1.5e-notify-acl-hazard | `redis.call` PUBLISH by unprivileged user | INFO: not reproduced (`PUBLISH` inside the script not denied) | not applicable | not applicable (no ACL) |

Notes on the matrix:

- A `PASS` or `FAIL` on R1.8-mset-control or R1.5e-concurrency in a
  negative-control profile validates the control, not the server. The tables
  above say which profile each cell comes from.
- R1.5e-crash on EloqKV: the E run (LIMIT) and the E2 rerun (PASS) disagree.
  The rerun uses a deterministic Pub/Sub spin beacon, which is what makes
  the kill provably mid-script. E2 is the authoritative result. E is kept
  only to show the rerun changed the harness, not the server.
- `R3.1 undeclared` on Garnet `aof-wait-tx` is a real FAIL with
  `receipts=1998` of 2,000 and no duplicate versions. The `aof-wait-notx`
  control passes. The cause was not investigated.
- The R7.5 stall note in section 1 reflects the Garnet run only. The EloqKV
  run shows no publisher stall.
- Lavik `R1.5a` to `R1.6` and `R3.1 undeclared` are FAIL or safe refusals caused
  by undeclared keys in the harness probes. They are not measurements of the
  publication contract on Lavik. Section 7.2 explains why.

## 4. Required flags and fail-closed admission rules

### 4.1 Garnet 2.2.14: why it does not meet the server and transport requirements

The required profile is `aof-wait-tx`. It is the most favourable configuration
the harness runs, and it still fails the publication contract:

- Crash atomicity of a publication script fails (R1.5e-crash, R3.2, R2.3).
  `--lua-transaction-mode` does not change that.
- Durability per acknowledged write is not proven by `fsync` (R2.2). The
  commit barrier is `COMMITAOF`, not a per-publication `WAITAOF` (R4.7). The
  server qualification rule of a same-connection `WAITAOF 1 0` after every publication
  cannot be satisfied.
- `noeviction` cannot be read (R8.6, R4.9-garnet-verify). The fail-closed
  check for the first condition of server qualification section 5.1 has no source.
- Restricted ACL users cannot read `CONFIG` or `INFO persistence` or
  `INFO memory` (R4.6), so connect-time proof is impossible for them.

Required flags, as the harness runs them:

```
--aof --aof-commit-wait --aof-commit-freq 0 --checkpointdir /data --lua --lua-transaction-mode --bind 0.0.0.0 --port 6379 --recover
```

`--recover` is passed on every start by the harness. Behaviour without it was
not tested.

### 4.2 EloqKV 1.3.8: why it does not meet the server and transport requirements

The required profile is `wal`. It is the strongest EloqKV configuration in the
evidence, and it still fails:

- Server-clock leases and fencing tokens cannot run inside a script (R4.1 to
  R4.8). Server qualification section 4 rule 6 is not satisfiable.
- Expired-key handling through `EVAL` hangs (R4.3).
- Native transactions do not abort on intermediate failures (R1.1-acid,
  R1.3-acid), so the publication cannot rely on `MULTI`/`BEGIN` semantics.
- Neither `WAITAOF` (R4.7) nor `ACL` (R4.6) exists, and the eviction policy is
  not visible (R8.6, R4.9-eloqkv-verify). Server qualification conditions 1 and 2 both
  fail.
- The WAL default is a deployment hazard: the harness passes `enable_wal=true`
  explicitly, and an operator who relies on the shipped default would lose
  ACKed batches on `SIGKILL` (`nowal` R2.1, 1000/1000 lost).

Required flags, as the harness runs them:

```
--enable_wal=true --enable_io_uring=false --core_number=2 --node_memory_limit_mb=512
```

### 4.3 EloqData Lavik 0.3.2: why it does not meet the server and transport requirements

The required profile is `direct`. It is the strongest Lavik profile in the
evidence, and it still fails:

- No server clock inside a script (R4.1 to R4.8). Server qualification section 4 rule 6 is
  not satisfiable. The publication probes pass the client clock in `ARGV`
  instead, which server qualification does not accept.
- No synchronous fsync per acknowledged write (R2.2). Zero fsync-family calls
  over 300 ACKed writes. Acknowledged-write loss is zero in the `SIGKILL` runs
  (R2.1), but that test shows process-crash behaviour only, not power loss
  (`SIGKILL` note in `tools/redis-compat/README.md`).
- No `WAITAOF` (R4.7) and no `ACL` (R4.6). The CRC and flush settings are not
  visible at connect time (R4.9-lavik-verify), so an operator cannot confirm
  `direct` against `direct-default`. The flags made no measured difference in
  R2.1, since both profiles lost 0/1000.
- The eviction policy is visible (R8.6, R4.9-lavik-verify PASS), and the
  fail-closed OOM refusals are clean (R1.9). These passes do not offset the
  three blockers above.

Required flags, as the harness runs them, with `--security-opt seccomp=unconfined`:

```
--data-size-mb=1024 --threads=2 --record-crc --flush-max-ms=1
```

### 4.4 Fail-closed behaviour in `studiofs-meta`

The crate has no `garnet_version`, `eloqkv_version` or `lavik_version` field,
and no other Garnet-, EloqKV- or Lavik-specific gate. A grep of `crates/` for
`garnet`, `eloqkv` and `lavik` returns nothing. The protection is the generic
identification rule of the transport:

- `identify` in `crates/studiofs-meta/src/redis_transport/probe.rs:307` accepts
  a server as Valkey only through `valkey_version` or `server_name:valkey`,
  and as Redis OSS only through `redis_version`. Anything else is
  `Unknown`.
- `evaluate_admission_for` in `probe.rs:194` refuses `Unknown` servers, and
  refuses Redis OSS below 8.0.3 and Valkey below 8.1.3 (`probe.rs:11-13`).
- None of the three servers was run through the transport, so the admission
  outcome is not recorded. A server that identified as Redis OSS 8.0.3 or
  Valkey 8.1.3 would pass the identification step. It would still fail on its
  first durable write, because `WAITAOF` is unknown on both (R4.7), and the
  write path fails closed.

This is the contract to keep. Garnet, EloqKV and Lavik are not to be added as
accepted identities. Any future identity change needs its own evidence run
against the rules in section 4 of this document.

## 5. Licensing boundary

- **Garnet 2.2.14**: MIT (GitHub licence API for `microsoft/garnet`). The
  image is pulled from GHCR by digest. The repository holds no Garnet binary.
  Licence is not a reason for the NO-GO verdict; the verdict is technical.
- **EloqKV 1.3.8**: upstream is dual **GPLv2 / AGPLv3**. The Dockerfile header
  states this (`tools/redis-compat/docker/eloqkv.Dockerfile:2`). GitHub's
  licence detection returns `NOASSERTION` for `eloqdata/eloqkv`, so the
  Dockerfile header is the source for this statement.
  - **Permitted use:** EloqKV may be considered only as an external,
    user-operated server reached over the RESP wire protocol. It must never be
    vendored, copied, or linked into `studiofs-cli`.
  - **What the repository holds:** the Dockerfile downloads the release tarball
    at build time and verifies its SHA-256. The repository holds no EloqKV
    binary, source, or library. The image is built on the operator's machine.
- **Lavik 0.3.2**: Apache-2.0 (GitHub licence API for `eloqdata/lavik`). The
  licence is permissive, so the NO-GO is technical, not licensing.
  - The repository holds no Lavik binary or source. The Dockerfile downloads
    the minimal release tarball at build time and verifies its SHA-256
    (`tools/redis-compat/docker/lavik.Dockerfile:10`). The image is built on the
    operator's machine.

## 6. Evidence runs

| Run ID | Server | Scope | Records | Status counts | Committed summary |
| --- | --- | --- | --- | --- | --- |
| `20261206T122142Z-87e205-atomicity+durability+limits+oom+pubsub_streams+script_isolation+server_semantics+smoke` | Garnet 2.2.14 | full run, eight modules, four profiles | 144 | PASS 59, FAIL 20, LIMIT 21, INFO 28, UNSUPPORTED 16, ERROR 0 | `redis-compat-evidence/2026-12-06-garnet-full-run-summary.md` |
| `20261206T123121Z-cb3667-atomicity+durability+limits+oom+pubsub_streams+script_isolation+server_semantics+smoke` | EloqKV 1.3.8 | full run, eight modules, four profiles | 97 | PASS 44, FAIL 13, LIMIT 9, INFO 17, UNSUPPORTED 14, ERROR 0 | `redis-compat-evidence/2026-12-06-eloqkv-full-run-summary.md` |
| `20261206T124959Z-1b1090-atomicity+script_isolation` | EloqKV 1.3.8 | updated rerun of `atomicity` and `script_isolation`, with the deterministic Pub/Sub spin beacon and the R1.3-acid write-error assertion | 33 | PASS 21, FAIL 1, LIMIT 3, INFO 7, UNSUPPORTED 1, ERROR 0 | same file as above, rows for R1.3-acid, R1.5e-crash, R3.2, R3.3, R3.4 |
| `20261206T124226Z-89799f-atomicity+script_isolation` | EloqKV 1.3.8 | intermediate rerun, superseded by `124959Z` | 33 | PASS 22, LIMIT 3, INFO 7, UNSUPPORTED 1, ERROR 0 | not committed. Used only for the R1.5e-crash spin beacon design. Its R1.3-acid row is PASS, pre-assertion |
| `20261206T130201Z-87e5f4-atomicity+durability+limits+oom+pubsub_streams+script_isolation+server_semantics+smoke` | Lavik 0.3.2 | base full run, eight modules, four profiles (`direct`, `direct-default`, `direct-lowram`, `direct-2g`) | 100 | PASS 46, FAIL 13, LIMIT 15, INFO 14, UNSUPPORTED 7, ERROR 5 | `redis-compat-evidence/2026-12-06-lavik-full-run-summary.md` (merged with the rerun; see section 7.1) |
| `20261206T131216Z-7309f6-durability+script_isolation+atomicity` | Lavik 0.3.2 | rerun of `durability`, `script_isolation` and `atomicity`, with declared-key durability scripts and in-flight observation without the Lua PUBLISH beacon | 34 | PASS 16, FAIL 7, LIMIT 3, INFO 8, UNSUPPORTED 0, ERROR 0 | same file as above; 34 rows of the merged table come from this run |

Each `summary.md` is under `target/redis-compat/<run-id>/`. The `results.json`
files stay on the evidence host. The EloqKV full-run summary and the EloqKV
rerun are the same server, so the matrix in section 3 cites `124959Z` for every
row it covers.

To reproduce:

    python3 tools/redis-compat/harness.py run

Reruns of a changed product source require a rebuilt binary before a mounted
E2E count, per `AGENTS.md`. These harness runs are not that test.

## 7. EloqData Lavik v0.3.2: NO-GO

Section 1 gives the strong passes and the blockers. This section gives the
evidence scope, the rows that are not server verdicts, and the conditions for
reassessment.

### 7.1 Evidence scope

- Server: `eloqdata/lavik` v0.3.2 from the GitHub release. The image
  `sfs1166-lavik:0.3.2-ubuntu24-amd64` is built from
  `tools/redis-compat/docker/lavik.Dockerfile`. Host Docker 29.9.3,
  linux/amd64.
- Two runs (section 6). The base run `20261206T130201Z-87e5f4` recorded 100
  records, including 5 `ERROR` rows. The rerun `20261206T131216Z-7309f6`
  recorded 34 records and no `ERROR`.
- The committed summary `redis-compat-evidence/2026-12-06-lavik-full-run-summary.md`
  is a merged view. It has 100 rows and no `ERROR` row (PASS 54, FAIL 13,
  LIMIT 10, INFO 16, UNSUPPORTED 7). Of its rows, 34 come from the rerun and 66
  from the base run. Each row was matched to a raw `results.json` record by
  requirement and status, and by observed text for the rerun rows. All 100
  matched.
- The 5 base-run `ERROR` rows (`R2.1` and `R2.2` in `direct` and
  `direct-default`, and `R2.4` in `direct`) were `undeclared key` harness errors.
  The rerun replaced them with the `R2.1` to `R2.4` rows in the merged table.
  The committed summary does not tag rows by run ID.

### 7.2 Rows that are not server verdicts

These Lavik rows are FAIL or refusal results caused by the harness, not by a
measured server property. Each one needs a declared-key probe before a Lavik
re-run is compared against the tables:

- `R1.5a`, `R1.5b`, `R1.5c` and `R1.6` FAIL with `ERR Script attempted to access an undeclared key`. The
  publication script touched keys that its `KEYS` list did not declare, and
  Lavik rejected the access. The same fence cases pass with declared keys in
  `R1.5e-fences` (10/10), and the end-to-end publication passes its fence and
  concurrency checks in `R1.5e-concurrency` (800/800). Those two rows are the
  evidence for the publication contract on Lavik.
- `R3.1 (undeclared)` refused all 2000 scripts with the same error and left
  zero writes. The probe expects work to apply, so it reports FAIL. The
  refusal is the fail-closed behaviour StudioFS wants for undeclared keys.
- `R1.5d` FAILs with the round trip not exact (`mismatches=[]`). The summary
  does not isolate the cause, so the row stays open.
- `R1.5e-success` FAILs on a real server behaviour: `PUBLISH` inside a script
  is refused. Its side effects were applied, so this is a notification gap, not
  a lost write.
- The `TIME` rows (R1.5a-time, R1.5a, R1.5b, R1.5c, R1.5d, R1.6) carry the note
  `Lua TIME unsupported: now_ms from client clock in ARGV`. That is the
  harness workaround, not a Lavik result.
- Not run on Lavik: `R1.1-acid`, `R1.2-acid`, `R1.3-acid`, `R1.5e-acid-crash`
  (no native `BEGIN`), `R3.5`, `R4.10`, and the Garnet/EloqKV tier probes.

### 7.3 Conditions for reassessment

Lavik can be reassessed only when upstream adds all three of these gaps:

1. A server `TIME` that a script can call, so that leases and fencing tokens
   use the server clock (R4.1 to R4.8).
2. A synchronous power-loss fence per acknowledged write, such as `fsync` or
   FUA, shown by R2.2 as at least one fsync-family call per ACKed write.
3. A runtime durability confirmation, `WAITAOF` or an equivalent, together with
   `ACL`, and visible CRC and flush settings (R4.6, R4.7, R4.9-lavik-verify).

The harness also needs the declared-key fix in section 7.2 before a rerun.

### 7.4 Deployment constraints

- Lavik requires Linux 6.1 or newer with usable io_uring. The upstream README
  states this for both release variants.
- Under Docker, the container runs with `--security-opt seccomp=unconfined`
  (`servers.py`, `security_opt`). The Dockerfile itself does not set it.
- The requester reports that the Docker Hub image `eloqdata/lavik:0.2.0` lags
  the GitHub v0.3.2 release. This review did not verify that claim. The harness
  builds from the release tarball, so it does not depend on the Docker Hub tag.

## 8. Lavik and the rest of the candidates

Lavik passes the crash-atomicity rows that Garnet fails, and it matches EloqKV
on them and on acknowledged-write loss (R2.1). It is still NO-GO, because it has
no server clock (R4.1), no per-write fsync fence (R2.2), and no runtime
durability or ACL verification (R4.6, R4.7). EloqKV passes the per-write fsync
row, which Lavik lacks. Both EloqKV and Lavik fail on the clock.
