# SFS-1252 local foreground observation

Compile `studiofs-vfs` with `--features local-demand` to expose the in-process VFS API.
The CLI includes these hooks by default. The table is initialized only on opt-in.
The local feature alone has no daemon, tier command, durable history, peer report, policy input
or automatic action. SFS-1252 and the SFS-1269 backup gate remain open.

## What a sample means

A trusted VFS owner calls `StudioVfs::enable_local_demand()` once and queries
the returned [local table](../crates/studiofs-vfs/src/vfs/demand.rs) with
`sample(DemandKey)`. Repeated opt-in returns the same table until teardown.
The caller supplies a known key. No path, inode list or content leaves the
process. No ordinary client, provider operation or POSIX timestamp changes.

| Key | Evidence | Exclusions |
| --- | --- | --- |
| BaseRead, inode and immutable object ID | Successfully assembled caller bytes entirely covered by one base segment, including warm StudioFS payload cache hits | Read-only snapshot mounts are excluded. No guesses for overlays, mixed segments, sparse gaps, local drafts or unlabelled cached windows |
| AcceptedWrite, inode and local writer epoch | Writer stack accepted bytes for the matched handle after validation and reservation | No claim of durability, eventual publication or success of a later strict barrier |

Read identity describes the actual immutable payload used by this inode.
It does not certify the whole file generation. A new file version reusing
that object can share this history. Never merge the two key types or infer
current publication from them. An advisory observer cannot use a prepared
epoch alone. The regression `prepared_published_read_uses_new_local_write_after_overlay_commit`
shows a read can serve replacement data after preparation.

Write samples follow the epoch in the accepted
[writer slice](../crates/studiofs-vfs/src/vfs/writer_stack.rs). Growing a
file after a shrink can advance the dirty inode epoch immediately after
acceptance. Later writes can therefore appear under a different epoch.
Using the later dirty epoch would mislabel the earlier slice.

A sample coalesces saturating byte counts over a fixed 60-second window
starting on first observation. A revisit means the same key returned to
the first observed file offset in that window. Adjacent chunks of a single
forward pass add bytes without a revisit. An offset replay can be a retry.
It establishes neither deliberate reuse nor a reason to recall a file.
The table has 512 directly mapped slots. Collisions replace a row, busy
slots drop a sample, and inactive rows become invisible at expiry. Restart
begins empty. A miss is unknown. There is no wall-clock dependency, queue,
per-callback allocation in the observer, blocking acquisition or network call.

## Call boundaries

- The [Linux bridge](../crates/studiofs-linux-fuse/src/low_level.rs) uses
  `read_into_fh` and both borrowed and owned deferred writes. The [handle
  path](../crates/studiofs-vfs/src/vfs/sync_ops.rs) passes the mounted handle.
  The [reader](../crates/studiofs-vfs/src/vfs/read_path.rs) checks the
  successful segments after writer claims and assembly. It clips speculative
  reads to the caller length. Write fallbacks and strict and opportunistic
  paths converge at one writer acceptance point.
- [Window hits](../crates/studiofs-vfs/src/vfs/io_ops.rs) and [RAM chunk
  hits](../crates/studiofs-vfs/src/vfs/ram_readahead.rs) can return before
  segment resolution. Their owner generations fence invalidation but cannot
  identify served payloads. Counting them safely needs immutable span
  provenance retained through fill, invalidation, hit and partial copy.
  Kernel cache hits are invisible. Missing evidence cannot certify coldness.
- Inode-only reads, retained copies, [retained views](../crates/studiofs-vfs/src/vfs/retained_views.rs)
  and RAM fills use maintenance origin. Prefetch, cache scrub, tier probes
  and provider reads never emit demand. A headless backup must remain on
  maintenance APIs, never synthesizing a mounted request. This checkout
  has no headless backup integration to run. A program reading through the
  OS mount cannot be distinguished from another application at this layer.
  Native callback traffic is an approximation of foreground demand.

Source check against `origin/main` at
`04a99dd26132b241438b4eb7109c1f3e0a243ab7` found the headless
`studiofs-data` backup reader (Git blob
`720aff7cac9b51b21f92597f6936c495f582da25`). Its `copy_latest`
reconciles the source and uses `DataStore::with_profile(IoProfile::Read)`
to stream original keys via `get_payload_by_key_with_stats` and authenticated
decode. It never enters either mounted handle path. That profile alone
does not prove background scheduling or bandwidth limits. The integrated
mirror test must still verify origin, lag, bytes, lack of restores and no
increment to a known foreground sample. No backup-author files changed.

## Peer summaries need a separate contract

See the separate opt-in [shared range experiment](sfs-1252-shared-demand.md)
for bounded replacement batches and their remaining limitations.

The [shared ports](../crates/studiofs-meta/src/shared_metadata/ports.rs)
have session fencing and best-effort change hints. Neither carries bounded,
replaceable observations with expiry and duplicate suppression. Publishing
access events as tier xattrs would advance the metadata head and conflict
with unrelated policy work. No such writes are made.

Before sharing, define an optional session-scoped replacement batch with
a fenced session incarnation, monotonic batch sequence and backend time
for expiry. Ignore old sequences and stale sessions, expire independently
of sender clock, cap rows and bytes, and keep gaps unknown. Test lost
replies, reconnects, delayed replay, clock skew and eviction on PostgreSQL
and Valkey. A whole-file answer also requires a verified generation and
coverage including warm return paths. Existing [movement and occupancy
limits](sfs-1251-protection.md) still apply.

## Linux timing experiment

The [ignored test](../crates/studiofs-vfs/src/vfs/demand_latency.rs) used
a synthetic 4 KiB resident published payload and repeated 4 KiB writes at
offset zero on another open file. It checked every returned length and
read buffer. The enabled run also checked the aggregate bytes before
starting writes. The test measured VFS handle calls in an unoptimized
test binary on flashnas, with no native bridge or remote service. It does
not establish release performance, sequential throughput or multi-client
overhead.

The first prototype kept a runtime switch in every build. Across nine
rotating runs, median p95 rose from 152.9 to 156.5 µs for reads and from
114.4 to 117.6 µs for writes even with collection off. This motivated the
default-off compile gate. The final comparison rotated four variants on
CPUs 8 and 9 for eight rounds. Each operation used 500 warmups then 5,000
timed samples per round. Values are medians of run percentiles in µs.

| Variant | Read p95 | Read p99 | Write p95 | Write p99 |
| --- | ---: | ---: | ---: | ---: |
| Parent code with timing loop | 151.68 | 163.65 | 114.40 | 124.46 |
| Default build | 152.38 | 162.33 | 114.96 | 128.24 |
| Feature compiled, idle | 153.87 | 171.66 | 115.96 | 128.27 |
| Feature compiled, sampling | 154.64 | 165.76 | 116.64 | 127.58 |

Default p95 was within 0.5% of the parent for both operations. Default
write p99 was 3.0% higher. Run ranges overlap, with parent write p99
119.37–128.50 µs and default 120.06–131.57 µs. Sampling read p99 ranged
from 162.51 to 223.35 µs. Treat this as a bounded comparison with noisy
tails. No zero-cost or general latency guarantee follows.
