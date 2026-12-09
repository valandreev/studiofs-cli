# SFS-1051: Valkey 9.2.1 metadata sizing (pilot)

Status: tooling ready, pilot only. The 512 MiB, 700 MiB and 1536 MiB tiers
have **not** been run to their ceiling on a host with the matching RAM, so no
VPS tier is certified by this page. Do not advertise 1 GiB or 2 GiB support
from these numbers.

## How to reproduce

    cargo build --release -p studiofs-meta --features redis --example valkey_metadata_bench
    python3 tools/valkey-bench/valkey_bench.py sizing --profile vps1g-700
    python3 tools/valkey-bench/valkey_bench.py fsync-compare --profile vps1g-700

`tools/valkey-bench/README.md` describes the phases, the profiles
(`profiles.json`) and the report files.

## Pilot run 20261209T101900Z-7019e1 (vps1g-700)

Settings: Valkey 9.2.1 in a 700 MiB container with swap disabled,
`maxmemory 450mb`, `noeviction`, `appendfsync always`, auto rewrite at 100 % /
64 MiB. Load: three concurrent real Redis-backed clients, 2,000 files each per
round with the default mix. Host: 2 vCPU, 2.6 GiB RAM (not a 1 GiB host), VM
disk. The run was stopped after 8 rounds, before the ceiling.

| Round | Files | Objects | `used_memory` | Container (cgroup) | AOF |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0 | 6,000 | 23,837 | 18 MiB | 67 MiB | 21 MiB |
| 3 | 24,000 | 93,141 | 65 MiB | 141 MiB | 82 MiB |
| 5 | 36,000 | 140,995 | 98 MiB | 155 MiB | 116 MiB |
| 7 | 48,000 | 189,656 | 129 MiB | 158 MiB | 90 MiB |

Peaks over the run: container 243 MiB, `used_memory` 148 MiB, AOF 169 MiB,
data directory 248 MiB (old and new AOF during a rewrite). The container was
never near its 700 MiB cap and was never OOM-killed. No write was refused,
so the `noeviction` ceiling was not reached.

Forced `BGREWRITEAOF` during writes: copy-on-write 2.7 MB at 65 MiB of data
(0.36 s) and 3.3 MB at 129 MiB (1.64 s).

### Memory per key family (round 5, 36,000 files, 141,000 objects)

| Family | Size | Elements | Bytes per element |
| --- | ---: | ---: | ---: |
| `gc:frags` (upload ledger) | 32.3 MiB | 140,995 | 240 |
| `gc:uploads` (upload ledger) | 32.3 MiB | 140,995 | 240 |
| `snap:iref` | 9.9 MiB | 162,369 | 64 |
| `chk:blob:*` (serving checkpoint) | 9.3 MiB | one checkpoint | about 270 per file |
| `snap:reach:open` | 5.1 MiB | 129,345 | 41 |
| `snap:refcnt` | 5.1 MiB | 129,345 | 41 |
| `trash:auth` | 0.6 MiB | 3,842 | 176 |
| `snap:reach:hist` | 0.6 MiB | 11,431 | 54 |
| `gc:cand` | 0.3 MiB | 6,492 | 46 |

The upload ledger keeps one `gc:uploads` and one `gc:frags` record for every
payload object ever uploaded, so it is two thirds of the dataset: about 480 B
per object. The total is about 730 B of `used_memory` per payload object, or
about 2.8 KiB per file with this mix (3.9 objects per file).

An unverified linear extrapolation puts the 450 MiB `maxmemory` ceiling near
165,000 files / 650,000 objects, before the second checkpoint copy held during
a checkpoint switch. It must be measured, not quoted.

### Latency on this host

Server-side command latency stayed flat as the dataset grew: `FCALL` p50
0.6 ms / p99 5 ms, `XRANGE` p50 0.14 ms, `WAITAOF` and `PUBLISH` a few
microseconds. Valkey's latency monitor recorded `aof-fsync-always` stalls up
to 3.7 s; this VM's disk is known to stall on writeback bursts, so these and
the client flush latency (p50 0.3–0.8 s, p95 up to 5 s, including client-side
replay and local `redb` commits) do not describe an SSD VPS.

## Findings

- **Fixed:** Redis replay continued a multi-chunk `XRANGE` from `(<bv>-<seq>)`,
  which Valkey rejects; a client catching up more than 512 events in one page
  could not replay or flush (`bcf6a67d`).
- **Recoverable, by contract:** event-log pruning moves up to the new checkpoint
  version, so a live writer a few versions behind gets `RebootstrapRequired`
  on flush and must import the checkpoint before it can publish
  (`docs/pg-sync-contract.md`, finite remote history). The generator recovers
  with `sync_metadata` the way a mount's background loop does and counts it.
- **Open:** Pub/Sub propagation to the second peer grew from about 0.2 s to
  about 9.5 s as the dataset grew, while the first peer often saw the change in
  0.2–0.6 s. Not yet explained.
- **Open, not reproduced:** one early pilot round reported `inode not found` for
  a file the writing client still tracked as live. Three reruns and the full
  pilot did not reproduce it; the generator now records lookup and sync state
  if it recurs.
- The generator (three clients in one process) reached 754 MiB RSS, so on a
  1 GiB host it must run on another machine.

## Remaining for SFS-1051

- `sizing` to the ceiling for `vps1g-512` and `vps1g-700` on a 1 GiB host
  (951 MiB visible), with the generator off the host.
- `sizing` for `vps2g-1536` on a 2 GiB host with the `crashkernel` reservation
  removed (Ubuntu reserves 320 MB at 2–4 GiB, leaving 1637 MiB visible).
- `fsync-compare` (`always` versus `everysec`) on SSD storage.
- Cold-join, restart (AOF load) and post-ceiling behavior at full size.
- Then pass/fail per tier and the sizing section of `docs/redis-operations.md`.
