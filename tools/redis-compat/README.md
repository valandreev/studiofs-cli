# Redis-compatible backend compatibility harness (SFS-1040)

A reproducible external-server harness that measures the storage semantics a
StudioFS shared-metadata adapter would rely on. It runs against pinned Kvrocks,
Redis OSS, Valkey, Microsoft Garnet, EloqKV and EloqData Lavik servers (tag and
digest in `servers.py`; EloqKV and Lavik are built locally) and writes
requirement-by-requirement evidence. The conclusions live in
`docs/architecture/redis-compatible-backend-feasibility.md` (SFS-1040) and
`docs/architecture/garnet-eloqkv-backend-feasibility.md` (SFS-1166).

Requirements: Docker and Python 3.11+ (stdlib only). The durability probe
starts an `alpine:3.20` sidecar with `strace` (`--cap-add SYS_PTRACE`) and needs
network access for `apk add`. Lavik needs a Docker host kernel with io_uring
(Linux 6.1 or newer); the harness runs it with `seccomp=unconfined`.

    python3 tools/redis-compat/harness.py list
    python3 tools/redis-compat/harness.py run                          # everything, ~10-15 min
    python3 tools/redis-compat/harness.py run --probes script_isolation --servers kvrocks
    python3 tools/redis-compat/harness.py cleanup                      # remove leftovers of finished runs (see below)
    python3 -m unittest tools/redis-compat/test_resp.py tools/redis-compat/test_harness_cleanup.py   # no Docker

`cleanup` only touches containers and volumes that carry this harness's
`sfs1040.run` label; a name match is never enough, so other projects on a shared
Docker host are safe. A labelled container or volume is kept while the harness
process that created it may still be running (checked with a POSIX signal-0
probe), so a run that has created its volume but not yet its container is safe
too. `SFS1040_DOCKER_TESTS=1` adds a Docker-backed test of that case. On
Windows the owner cannot be checked without terminating it, so nothing is
removed automatically there; `--force` removes all labelled resources.
Resources from older harness revisions whose owner labels are missing are kept
too, until `--force`. Those revisions also left unlabelled named volumes
behind. A name match does not prove ownership on a shared Docker host, so
`cleanup --legacy` only lists unattached, unlabelled volumes named
`sfs1040-<server>-<profile>-<8 hex>-data`. Remove one you know to be a
leftover with `cleanup --remove-legacy-volume NAME`; any name that is not a
listed candidate is refused.

Each run writes `target/redis-compat/<run-id>/results.json` (all evidence) and
`summary.md` (one row per record). Statuses: `PASS`, `FAIL`, `LIMIT` (works with
a documented bound), `INFO` (a fact, not a verdict), `UNSUPPORTED`, `ERROR`
(harness problem, including a failed container or volume teardown; the run
exits non-zero). Run directories carry a random suffix and are never reused.

| Module | Requirements |
| --- | --- |
| `smoke` | R0 pinned images boot in every profile; binary round trip |
| `atomicity` | R1 MULTI/EXEC/WATCH, Lua error semantics, the fenced publication script, Lua limits, script cache durability |
| `durability` | R2 ACK-then-SIGKILL loss, fsync syscalls per ACK, kill during a large script, lost-reply retry |
| `script_isolation` | R3 script serialization with declared vs undeclared keys, mid-script SIGKILL, dirty reads, EXEC visibility |
| `server_semantics` | R4 server TIME in Lua, leases and fencing tokens, TTL visibility, SELECT/namespaces, restricted ACLs, WAITAOF, lock leases |
| `pubsub_streams` | R7 Pub/Sub delivery, reconnect, slow subscribers, keyspace events, streams and sorted sets as a versioned log |
| `oom` | R1.9 publication at the memory limit: refused before any write, or applied completely |
| `limits` | R8 bulk length, large single-key vs chunked checkpoints, 1 GiB and 2 GiB memory caps, noeviction verification |

SIGKILL tests prove process-crash behavior only: the kernel page cache survives
a container kill. The fsync syscall counts from R2.2 are the power-loss proxy.

The harness contains no JuiceFS code; the upstream comparison in the
feasibility document is a clean-room prose summary.

## Server matrix

`python3 tools/redis-compat/harness.py run` runs every server in `servers.py`
unless `--servers` selects some. Each server is listed with its pinned input and
its profiles (the `--servers` names are in parentheses).

| Server | Pinned input | Profiles |
| --- | --- | --- |
| Kvrocks 2.12.1 (`kvrocks`) | `apache/kvrocks:2.12.1@sha256:90ec54027bcad4abc786c70b2b4ec3b9f2ac0d8a5879907738707c7330ddc89c` | `sync`, `nosync`, `sync-lowram` |
| Redis OSS 8.0.3 (`redis`) | `redis:8.0.3@sha256:be0a135f1955140436b9114da96dd22fbedb874469400b6ef458cc0d42155de0` | `aof-always`, `aof-everysec`, `volatile` |
| Valkey 9.2.1 (`valkey`) | `valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70`, the image the E2E and live tests use (SFS-1052). The 2026-12-06 evidence used 8.1.3 | `aof-always`, `aof-everysec`, `volatile` |
| Microsoft Garnet 2.2.14 (`garnet`) | `ghcr.io/microsoft/garnet:2.2.14@sha256:9ea4c7f379e0366e5647c94ddbe17710d3aba434a92d974658dd90e4a3efc4ed`, pulled | `aof-wait-tx`, `aof-wait-notx`, `aof-async-tx`, `aof-wait-tier` |
| EloqKV 1.3.8 (`eloqkv`) | Built from `docker/eloqkv.Dockerfile` over `ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391`. Release tarball `eloqkv-1.3.8-rocksdb-ubuntu24-amd64.tar.gz`, SHA-256 `5efa93fe78b3701a990eff7b55b85225467edff5146cd9c7414e4271fe74e857` | `wal`, `nowal`, `wal-lowram`, `wal-2g` |
| EloqData Lavik 0.3.2 (`lavik`) | Built from `docker/lavik.Dockerfile` over the same Ubuntu 24.04 digest. Release tarball `lavik-v0.3.2-linux-x86_64-minimal.tar.gz`, SHA-256 `1c7d8ffcb1c048199882536465b6f6a5eff2c05787441023de0a4576351f39a0` | `direct`, `direct-default`, `direct-lowram`, `direct-2g` |

The `docker/` Dockerfiles build their images only when the image is missing.
Each downloads the release tarball at build time and checks its SHA-256, so
`sha256sum -c` fails the build on a mismatch. Neither repository stores an
EloqKV or Lavik binary or source.

- **Garnet** is MIT-licensed (upstream).
- **EloqKV** is dual GPLv2 / AGPLv3 (upstream). It may be used only as an
  external, user-operated server over RESP. Never vendor, copy or link it into
  `studiofs-cli`.
- **Lavik** is Apache-2.0 (upstream). It needs `seccomp=unconfined` for io_uring,
  which the harness sets on the container.
- Kvrocks, Redis OSS and Valkey licences are not assessed here.

Run one server or a subset:

    python3 tools/redis-compat/harness.py run --servers lavik
    python3 tools/redis-compat/harness.py run --servers eloqkv,garnet

## Evidence

- `docs/architecture/redis-compatible-backend-feasibility.md`: SFS-1040 verdicts
  for Redis OSS and Valkey (conditional GO), and Kvrocks (NO-GO).
- `docs/architecture/garnet-eloqkv-backend-feasibility.md`: SFS-1166 verdicts,
  all NO-GO: Microsoft Garnet 2.2.14, EloqKV 1.3.8 and EloqData Lavik 0.3.2.
  It has the compatibility matrix, the fail-closed admission rules and the
  Lavik section (section 7).
- `docs/architecture/redis-compat-evidence/`: committed run summaries. The
  Garnet and EloqKV summaries cover their full runs. The Lavik summary is a
  merged view of two runs, described in section 7.1 of the companion report.
  Raw `results.json` and `summary.md` files stay under `target/redis-compat/`
  and are not committed.
