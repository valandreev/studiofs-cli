# Redis-compatible backend compatibility harness (SFS-1040)

A reproducible external-server harness that measures the storage semantics a
StudioFS shared-metadata adapter would rely on. It runs against pinned Kvrocks,
Redis OSS and Valkey images (tag and digest in `servers.py`) and writes
requirement-by-requirement evidence. The conclusions live in
`docs/architecture/redis-compatible-backend-feasibility.md`.

Requirements: Docker and Python 3.11+ (stdlib only). The durability probe
starts an `alpine:3.20` sidecar with `strace` (`--cap-add SYS_PTRACE`) and needs
network access for `apk add`.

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
