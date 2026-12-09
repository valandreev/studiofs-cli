# Valkey VPS sizing benchmark (SFS-1051)

Measures how much StudioFS metadata a memory-capped Valkey 9.2.1 holds, what
AOF rewrites, restarts and cold client joins cost, and how `appendfsync always`
compares with `everysec`. Results: `docs/perf/sfs-1051-valkey-vps-sizing.md`.

Requirements: rootful Docker with cgroup v2 (rootless or userns-remapped Docker is refused), Python 3.11+ (stdlib only), and the
release generator:

    cargo build --release -p studiofs-meta --features redis --example valkey_metadata_bench

## Commands

    python3 tools/valkey-bench/valkey_bench.py sizing --profile vps1g-700 [--files 2000] [--clients 3]
    python3 tools/valkey-bench/valkey_bench.py fsync-compare --profile vps1g-700
    python3 tools/valkey-bench/valkey_bench.py cleanup

`sizing` starts Valkey with the profile's container cap (swap disabled) and
`maxmemory`, then repeats rounds of concurrent real Redis-backed clients
(`crates/studiofs-meta/examples/valkey_metadata_bench.rs`) until a write is
refused under `noeviction`, `populate` fails with any other error, the server
dies, or `--max-rounds` is reached. Only a stop with `refused_oom: true` is a
ceiling measurement; `stopped_on_error` with `refused_oom: false` is an
incomplete run. Every
`--rewrite-every` rounds it forces `BGREWRITEAOF` during the writes, every
`--snapshot-every` rounds it registers a snapshot cut, and every
`--footprint-every` rounds it records `MEMORY USAGE` per key family. After the
fill it checks a cold client join, restarts the container (AOF load) and joins
again.

`fsync-compare` publishes the same event batches against `always` and
`everysec` servers. Mounts refuse `everysec`; the comparison is latency only.

## Output

`target/valkey-bench/<run-id>-<profile>/`:

- `results.json`: per round, the generator report (flush latency in the
  `benchmark_engine` OpReport field names, Pub/Sub propagation, rebootstraps)
  and a server snapshot (INFO memory/persistence, cgroup current/peak/events,
  server command latency, `LATENCY LATEST`, data directory size).
- `timeline.jsonl`: 0.5 s samples of cgroup memory, INFO, AOF size, host
  memory and generator RSS.
- `generator.log`, `valkey.log`.

The server password is random per run, never printed, and its config file is
removed with the server. `--s3-env FILE` passes `STUDIOFS_BENCH_S3_*` values
into the volume's format info; the generator never contacts S3.

## Host rules

Run each tier on a host with that much RAM visible: 1 GiB for `vps1g-*`,
2 GiB for `vps2g-*`. Ubuntu's default `crashkernel` reserves 320 MB on 2–4 GiB
machines. The generator holds three local client databases and is not part of
a VPS; run it elsewhere when the host has 1 GiB.
