# Measure Valkey 9.2.1 metadata sizing on 1 GiB and 2 GiB VPS hosts (SFS-1051)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It is maintained in accordance with `.agent/PLANS.md`.

## Purpose / Big Picture

StudioFS can keep shared metadata in a Redis-compatible server; Valkey 9.2.1 is the certified one. Valkey holds the whole dataset in RAM, so a small VPS has a hard ceiling on how much metadata it can hold. After this work an operator can read, in `docs/perf/sfs-1051-valkey-vps-sizing.md`, which container memory limit, `maxmemory` and AOF rewrite settings were tested on a 1 GiB host (512 MiB and 700 MiB container caps) and a 2 GiB host (1536 MiB cap), how many files and payload objects fit before Valkey refuses writes, what the AOF rewrite fork adds, how long a restart (AOF load) and a cold client join take, and what `appendfsync always` costs compared with `everysec`. Anyone can reproduce the numbers with `tools/valkey-bench/valkey_bench.py`.

## Progress

- [x] (2026-12-09) Read the issue, the Redis keyspace protocol (`docs/architecture/redis-metadata-keyspace-protocol.md` section 7) and the mount path (`open_meta_engine_with_options` with `MetadataBackend::RedisCompatible`).
- [x] (2026-12-09) Wrote the generator `crates/studiofs-meta/examples/valkey_metadata_bench.rs`, the orchestrator `tools/valkey-bench/valkey_bench.py` and `tools/valkey-bench/profiles.json`.
- [x] (2026-12-09) Built the generator and smoke-tested every phase on a 512 MiB cap (init, populate, trash, snapshot cut, forced rewrite, restart, cold join).
- [x] (2026-12-09) Fixed the Redis replay `XRANGE` continuation ID found by the pilot (`bcf6a67d`, regression test `chunked_xrange_continues_from_valid_exclusive_id`).
- [x] (2026-12-09) Pilot `sizing` on `vps1g-700` on a 2.6 GiB host, stopped after 8 rounds (48,000 files) at the user's request; results in `docs/perf/sfs-1051-valkey-vps-sizing.md`.
- [ ] Run `sizing` to the ceiling on `vps1g-700` and `vps1g-512` on a 1 GiB host, generator off-host.
- [ ] Run `fsync-compare` on the 1 GiB host.
- [ ] Run `sizing` on `vps2g-1536` once the host has 2 GiB RAM.
- [ ] Complete `docs/perf/sfs-1051-valkey-vps-sizing.md` with pass/fail per tier; update `docs/redis-operations.md` sizing section.
- [x] (2026-12-09) Validation: clippy `-D warnings` for the example, replay unit tests (32 passed), `cargo fmt --check`, Python compile check, `git diff --check`.

## Surprises & Discoveries

- Observation: Event-log pruning goes up to the new checkpoint version, so a live writer a few versions behind gets `RebootstrapRequired` on flush. This is the documented recoverable path (`docs/pg-sync-contract.md`); the generator recovers with `sync_metadata` like a mount's background loop.
- Observation: Redis replay continued a multi-chunk `XRANGE` from `(<bv>-<seq>)`; Valkey rejects the trailing `)`. Fixed in `bcf6a67d`.
- Observation: The upload ledger (`gc:uploads` + `gc:frags`) is about 480 B per payload object ever uploaded and two thirds of the dataset.
- Observation: Ubuntu's default `crashkernel` reserves 320 MB on 2–4 GiB VMs, so a 2 GB VM shows 1637 MiB; a 1 GB VM shows 951 MiB.
- Observation: Pub/Sub propagation to the second peer grew to about 9.5 s; one early round reported `inode not found` for a live file and did not reproduce. Both open.
- Observation: The benchmark host also runs the agent tooling (about 275 MiB RSS) and the generator. Neither is part of a production VPS. The server-side numbers (container cgroup, INFO, AOF) are unaffected; host-level swap and free memory are reported but do not describe a dedicated VPS.

## Decision Log

- Decision: Drive the server with real metadata clients (`open_meta_engine_with_options`, background workers on) instead of synthesizing keys in Python.
  Rationale: Only the real engine produces the exact key mix a mount writes (event stream and index, reachability, upload ledger, trash authority, sessions, chunked checkpoints published by the checkpoint coordinator, event-log pruning). FUSE and S3 do not change the Valkey footprint, and three mounted processes do not fit on a 1 GiB host next to the server.
  Date/Author: 2026-12-09 / Claude
- Decision: The `everysec` comparison uses raw event-batch publication through `RedisEventLogAdapter`, not mounted clients.
  Rationale: Mount admission refuses `appendfsync everysec`. The comparison is latency-only, as the issue requires; `everysec` stays unsupported for durable acknowledgement.
  Date/Author: 2026-12-09 / Claude
- Decision: The 2 GiB tier is tested at a 1536 MiB cap only.
  Rationale: The same 300–512 MiB OS/Docker reserve applies to every tier, so a 2048 MiB cap on a 2 GiB host is not a valid configuration.
  Date/Author: 2026-12-09 / Claude
- Decision: Container swap is disabled (`--memory-swap` equals `--memory`).
  Rationale: Valkey latency under swap is not acceptable for metadata, and an overflow must show up as a cgroup OOM, not as hidden swapping.
  Date/Author: 2026-12-09 / Claude

## Outcomes & Retrospective

Tooling, a replay fix and a pilot are delivered (2026-12-09). No tier is certified yet; the remaining runs are listed in Progress and in the results page.

## Context and Orientation

The Redis-backed mount engine is `PgMetaEngine` (`crates/studiofs-meta/src/pg_engine.rs`) over the backend-neutral port handle from SFS-1168; `open_meta_engine_with_options` (`crates/studiofs-meta/src/lib.rs`) opens it for a local `redb` file whose `FormatInfo.metadata.backend` is `RedisCompatible`. The keyspace is documented in `docs/architecture/redis-metadata-keyspace-protocol.md` section 3. Server requirements (AOF always, noeviction) and backup procedures are in `docs/redis-operations.md`.

The generator writes files the way the VFS publishes an uploaded write: `create_file`, local overlay slices (`flush_regular_file_overlay_slices_with_attr`), upload-ledger rows (`begin_fragment_uploads`, `confirm_fragment_uploads`), `mark_regular_file_overlay_objects_uploaded_if_match`, then `publish_regular_file_overlay_to_base_if_matches`. Deletes go either to trash (`retained_store().retain_namespace_entry`) or are permanent (`unlink` plus `remove_regular_file_graph`). Snapshot cuts are registered through `RedisSnapshotBackend::create_snapshot_v2`; no artifact worker runs, so snapshots stay `Creating` and keep their cut pin, which is what retains events and reachability history.

## Plan of Work

Build the example, run a short smoke on a 512 MiB cap, then run the long sizing runs. Each `sizing` run starts Valkey 9.2.1 with the profile's cap and `maxmemory`, initializes a volume, then repeats rounds of three concurrent clients each creating `--files` files with the default mix (70 % one block, 25 % 2–8 blocks, 5 % 16–64 blocks; 10 % setattr, 6 % rename, 4 % trash, 6 % delete per operation). Every fourth round forces `BGREWRITEAOF` during the writes; every tenth registers a snapshot cut; every fifth records the per-key-family memory. The run stops at the first refused write (`OOM` under `noeviction`), any other populate error (an incomplete run, not a ceiling), or a server death, then checks a cold client join, restarts the container to time the AOF load, joins again, and forces a final rewrite.

## Concrete Steps

From the repository root:

    cargo build --release -p studiofs-meta --features redis --example valkey_metadata_bench
    python3 tools/valkey-bench/valkey_bench.py sizing --profile vps1g-700 --s3-env target/valkey-bench/rustfs.env
    python3 tools/valkey-bench/valkey_bench.py sizing --profile vps1g-512 --s3-env target/valkey-bench/rustfs.env
    python3 tools/valkey-bench/valkey_bench.py fsync-compare --profile vps1g-700

Each run prints one line per round and the report path `target/valkey-bench/<run-id>-<profile>/results.json`; `timeline.jsonl` holds the 0.5 s samples.

## Validation and Acceptance

A tier passes when, with its tested settings: the container is never OOM-killed (`memory.events` `oom_kill` stays 0 and `OOMKilled` is false) including during forced and automatic AOF rewrites; an overflow surfaces as refused writes while reads, restart and a cold join keep working; and the measured ceiling (files and objects at the first refusal) is recorded. A tier that is OOM-killed or cannot restart fails and must not be advertised.

## Idempotence and Recovery

Every run uses a fresh run directory and fresh containers labelled `sfs1051.run`; `valkey_bench.py cleanup` removes leftovers. Data directories and client state are deleted after a run unless `--keep-data` is given. Server configs carry the per-run password and are removed with the server.

## Artifacts and Notes

To be filled with the key numbers from each run.

## Interfaces and Dependencies

No product interfaces change. The example depends only on public `studiofs-meta` APIs with the `redis` feature (default `postgres` feature on). The orchestrator uses the stdlib and `tools/redis-compat/resp.py`.
