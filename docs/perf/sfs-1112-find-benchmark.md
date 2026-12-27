# SFS-1112 · Warm Find walks at one million paths

**All 20 standalone walks finished within five seconds.** The slowest took
1.209 s on this Linux host. Every full query visited exactly 1,000,000 paths,
including the root, and emitted the expected 0 or 10,000 matches without
truncation. A tenfold increase in sequence width left the largest result batch
unchanged. Both foreground operations took longer at the median with
concurrent walks.

## Warm traversal

Five trials per layout and predicate, alternating predicate order between
rounds. Times are seconds in execution order within each row. The five-second
goal applies to an individual warm traversal without other callers.

| Layout | Matches | Trials (s) | Median (s) |
|---|---:|---|---:|
| Base | 0 | 1.043913, 1.045116, 1.042365, 1.055530, 1.039630 | 1.043913 |
| Base | 10,000 | 1.071874, 1.042356, 1.042691, 1.045273, 1.045431 | 1.045273 |
| 30% overlay | 0 | 1.193697, 1.192623, 1.186787, 1.184965, 1.188436 | 1.188436 |
| 30% overlay | 10,000 | 1.196680, 1.208799, 1.189574, 1.193036, 1.190934 | 1.193036 |

The overlay increased the median by 13.8% with no hits and 14.1% at 1%.
This comparison includes both the cursor merge and access to different
inode rows. The base runs came first. The two layouts share a process
and database. Setup took 390.716 s for base and 268.548 s for overlay.
The original probe at `cd61cbf4a` took 704.08 s.

## Foreground latency on the overlay

The corrected measurements at `16d752f4c` use warm ACLs and verified
attribute cache misses. The original results below show why controlling
these caches matters.

| Call | Walks | Calls | Pooled p50 | Pooled p99 | p99 vs alone |
|---|---:|---:|---:|---:|---:|
| getattr (µs) | 0 | 13,600 | 8.657 | 35.076 | reference |
| getattr (µs) | 1 | 5,769 | 9.895 | 29.617 | −15.6% |
| getattr (µs) | 2 | 6,062 | 10.451 | 29.611 | −15.6% |
| readdir (ms) | 0 | 425 | 20.129 | 29.410 | reference |
| readdir (ms) | 1 | 178 | 23.490 | 32.002 | +8.8% |
| readdir (ms) | 2 | 187 | 25.555 | 28.238 | −4.0% |

The baseline getattr medians now span 8.613–8.701 µs across all three
rounds. Both operations show a consistent rise in p50 with additional
workers. Lower p99 values in some loaded trials do not establish a
speedup. The loaded readdir p99s depend on the second slowest of only
178 or 187 calls. Individual rounds contain 56–68 loaded listings, so
their p99 is the single slowest call.

With foreground calls running, a single Find worker took a median 1.421 s
(three walks, 1.378–1.590 s). With two workers the individual median was
1.934 s (six walks, 1.580–2.217 s). The slower worker can keep running
after foreground sampling stops. All nine queries finished without
truncation, with one million predicate calls and 10,000 emitted matches each.

Across all nine trials the attribute cache recorded **25,472 misses and
zero hits** for the timed groups. The table includes every attempted
getattr in the miss column. The n columns count calls retained after
filtering for overlap, including 25,431 getattr calls.

| Round | Walks | Misses | getattr n | p50 µs | p99 µs | readdir n | p50 ms | p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0 | 4,512 | 4,512 | 8.701 | 34.076 | 141 | 20.201 | 26.168 |
| 0 | 1 | 1,856 | 1,836 | 10.020 | 30.350 | 57 | 23.928 | 26.809 |
| 0 | 2 | 1,920 | 1,907 | 10.503 | 29.456 | 59 | 25.663 | 28.659 |
| 1 | 0 | 4,448 | 4,448 | 8.613 | 35.782 | 139 | 20.089 | 33.394 |
| 1 | 1 | 1,824 | 1,822 | 9.906 | 28.875 | 56 | 23.595 | 30.742 |
| 1 | 2 | 1,952 | 1,951 | 10.481 | 29.396 | 60 | 25.571 | 27.753 |
| 2 | 0 | 4,640 | 4,640 | 8.654 | 34.500 | 145 | 20.104 | 23.071 |
| 2 | 1 | 2,112 | 2,111 | 9.801 | 29.457 | 65 | 23.218 | 33.753 |
| 2 | 2 | 2,208 | 2,204 | 10.382 | 30.249 | 68 | 25.390 | 27.500 |

### How foreground calls were measured

Both runs use the same geometry and replacement rule. The VFS fixture
deletes its database at exit, so the foreground-only rerun seeded a fresh
database and performed one full overlay identity check before timing.
The rerun took 674.76 s, including 383.986 s for the base import and
269.028 s for the overlay.
That rerun also counts predicate calls independently of the walker summary,
checks that each stream emits exactly 10,000 matches, and requires at least
one qualifying sample for each operation in every trial.

Each trial uses the overlay. A foreground thread calls `StudioVfs::getattr`
32 times in the second shot (stride 7,919 modulo 10,000), then calls
`StudioVfs::readdir` on the first shot's 10,000-frame directory. Each
attribute must identify the requested inode and each listing must have
10,000 names. Timers stop on return, before validating or dropping results.
The disjoint sequences keep listings from refilling the attribute targets.

In the corrected run, two untimed listings before **every** trial warm
effective permissions for both shots. The 20,000 frames fit together in
the 65,536-entry ACL cache. The test invalidates all 10,000 attribute
targets and checks that each target's ACL is still cached. The stride is
coprime to 10,000. A cap of 312 groups prevents reuse within a trial.
Each group checks the VFS attribute cache counters before and after the
32 calls, outside their timers and separate from readdir. Any hit or a
miss count other than 32 fails the run. These are misses in the VFS
attribute cache over warm local metadata.

A barrier releases the foreground and zero, one or two scoped workers. Each
worker runs one whole `*.dpx` query. Baselines aim for three seconds and
finish the current group. Loaded trials retain only calls entirely inside
the intersection of the active walk intervals. The test joins every worker.
The three rounds rotate the worker counts through 0/1/2, 1/2/0 and 2/0/1.
Percentiles use nearest rank. Pooled results weight trials by retained call
count. Boundary filtering can exclude a slow call crossing a walk boundary.

### Original foreground measurements, superseded

The original run at `cd61cbf4a` primed only the listing directory. The
first baseline paid for uncached ACL resolution on the other directory.
Later trials could reuse permissions, and restarting at the same frame
could reuse entries within the one-second attribute TTL. A focused test
reproduced both cache states. The first baseline getattr p50 was 20.167 µs,
then 8.572 and 8.548 µs. The original probe did not log attribute cache
counters, so its hit rate is unknown. Use the corrected comparison above.
The standalone walks and width probes preceded all foreground operations.

| Call | Walks | Calls | Pooled p50 | Pooled p99 | p99 vs alone |
|---|---:|---:|---:|---:|---:|
| getattr (µs) | 0 | 13,984 | 9.025 | 45.991 | reference |
| getattr (µs) | 1 | 5,980 | 9.734 | 30.333 | −34.0% |
| getattr (µs) | 2 | 5,907 | 10.261 | 28.090 | −38.9% |
| readdir (ms) | 0 | 437 | 19.665 | 24.364 | reference |
| readdir (ms) | 1 | 185 | 22.664 | 33.021 | +35.5% |
| readdir (ms) | 2 | 183 | 24.198 | 26.232 | +7.7% |

| Round | Walks | getattr n | p50 µs | p99 µs | readdir n | p50 ms | p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 0 | 4,640 | 20.167 | 56.078 | 145 | 19.427 | 25.032 |
| 0 | 1 | 1,824 | 9.771 | 29.358 | 56 | 22.612 | 33.021 |
| 0 | 2 | 1,888 | 10.283 | 28.498 | 58 | 24.296 | 27.194 |
| 1 | 0 | 4,640 | 8.572 | 35.144 | 145 | 19.863 | 24.189 |
| 1 | 1 | 1,840 | 9.850 | 31.300 | 57 | 23.289 | 34.246 |
| 1 | 2 | 1,962 | 10.277 | 27.975 | 61 | 24.191 | 26.232 |
| 2 | 0 | 4,704 | 8.548 | 32.992 | 147 | 19.677 | 27.657 |
| 2 | 1 | 2,316 | 9.621 | 30.330 | 72 | 22.429 | 29.031 |
| 2 | 2 | 2,057 | 10.227 | 27.574 | 64 | 24.080 | 25.745 |

## Memory and directory width

For a more demanding output test, `*` selects the search root and every
frame beneath it. The two directories sit at equal depth. Each width gets
one walk per layout, after the full warm runs and before foreground calls.

| Layout | Frames | Emitted | Peak rows | Live batch bytes | RSS before / peak (KiB) |
|---|---:|---:|---:|---:|---:|
| Base | 10,000 | 10,001 | 4,096 | 622,592 | 523,160 / 523,160 |
| Base | 100,000 | 100,001 | 4,096 | 622,592 | 523,160 / 523,160 |
| 30% overlay | 10,000 | 10,001 | 4,096 | 622,592 | 652,632 / 652,632 |
| 30% overlay | 100,000 | 100,001 | 4,096 | 622,592 | 652,632 / 652,632 |

The full 1% queries held at most 41 matches (7,585 bytes) per batch.
Zero-hit queries sent no batches. Peak process RSS across standalone full
walks was 523,160 KiB on base and 652,632 KiB after overlay import.
Only the first base sample rose above its starting RSS (+1,224 KiB).

Live batch bytes sum the occupied `WalkEntry` slice and the capacities of
its owned path vectors at the sink. The counter excludes unused vector
slots, allocator overhead, the DFS stack, metadata cursors and deferred
state. The walker streams ordered cursors and holds resume keys for the
current ancestry. It releases the read snapshot before each sink call.

For each standalone sample the probe resets this Linux process's peak RSS
by writing 5 to `/proc/self/clear_refs`. It records `VmRSS` before the call
and `VmHWM` afterward. This includes the warm database, allocator
and test runtime. Allocator slack retained from seeding can mask small
allocations. This Linux library test uses the system allocator (glibc 2.43).
The [CLI binary](../../crates/studiofs/src/main.rs) uses tracked mimalloc,
so these RSS levels do not predict a running mount's memory footprint.
The width comparison tests for growth on these trees. It cannot determine
the exact heap cost attributable to traversal alone.

## Reproduce

Run the [VFS probe](../../crates/studiofs-vfs/src/vfs/find/benchmark.rs)
from the workspace root. The small tests exercise the same generator and
cache controls.
The ignored test creates a temporary database under `target/studiofs-tests`
and deletes it on normal exit. Leave the machine free of builds while measuring.

```bash
set -o pipefail
mkdir -p target/sfs-1112/tmp
export TMPDIR="$PWD/target/sfs-1112/tmp"
export CARGO_BUILD_JOBS=6 CARGO_PROFILE_RELEASE_LTO=off
cargo test --locked --release -p studiofs-vfs --lib \
  vfs::find::benchmark:: -- --test-threads=1
cargo test --locked --release -p studiofs-vfs --lib \
  vfs::find::benchmark::million_paths -- --exact --ignored --nocapture --test-threads=1 \
  2>&1 | tee target/sfs-1112/repeat.log
```

To repeat just the corrected foreground comparison on a fresh fixture,
substitute `vfs::find::benchmark::million_paths_foreground` in the second
command and use a separate log file. The full probe also runs the corrected
foreground procedure at the newer commit.

### Measurement environment

- Original run on 2026-12-27 UTC at `cd61cbf4a38ffca84de7a113577fd8c968a0a580`,
  tree `8f5669801edcd9e100c7d314cb595723594b8d60`.
- Foreground-only rerun the same day at
  `16d752f4c574b3f0cae668c22486e02c97ad3643`,
  tree `95f0585c58cac9de842daa83a4a9cc5e2591146c`.
  Both runs used the production code at `6fe72e75395feb9866df5ad7982030647c2a3e49`.
- Intel Core i5-1235U, 10 cores and 12 hardware threads, 16,105,348 KiB
  RAM, local Btrfs. Ubuntu 26.04.1 LTS, Linux 6.18.15 x86_64. Ordinary host
  scheduling with all 12 CPUs available, no CPU pinning.
- Rust 1.100.1 (`20ddd0171`), LLVM 23.1.5, Cargo 1.100.1 and redb 5.0.1.
  Release library test harness, opt-level 3 and 16 codegen units. LTO was
  disabled for this build. The workspace release profile defaults to thin LTO.
- Both runs used offline Cargo builds, then invoked the test binary directly
  with a clean environment (PATH, HOME and TMPDIR), one test thread and
  external timeouts of 1,200 and 1,800 seconds respectively.
- Original test binary SHA-256
  `f72ff0c6ee188cf0242727470b8fb4ca6094334549c1876f63f1bc822819b09a`.
- Foreground rerun binary SHA-256
  `92ecd0df7d063546d5697017a089a4ab8d9cc01b112f585f654c4da320bfe74d`.

### Workload

The fixture creates an unstarted VFS and a fresh local redb engine with
remote namespace visibility checks enabled. It applies paired SetAttr and
AddEntry events for up to 4,096 entries per transaction through
`apply_replica_events_to_base`. Each regular file has committed metadata for
a synthetic 16 MiB frame. There are no payload objects. The directory layout
is `show/seq/shNNNN/comp/v001/beauty/shNNNN.beauty.FFFFFF.ext`.

The volume root, show, seq and four directories per shot give 79 directories.
Ten shots contain 10,000 frames each, eight contain 100,000 each and the final
shot contains 99,921. The default budget therefore covers exactly 1,000,000
distinct visible inodes. Every hundredth frame starting with the first is a
DPX. All others are EXR. The two basename globs are `*.mov` and `*.dpx`.

After base measurements the same database receives 299,975 file replacements
through `apply_replica_serving_state`. The zero-based frame index i selects a
replacement when `(37 * i) % 1000 < 300`. Each retains its raw key with a
different inode in the serving layer. Superseded base metadata remains in
the database. There are no added names, deletions, deferred creates, scratch
entries, dirty writers or explicit ACL rules in this throughput workload.

Each measured layout gets one untimed traversal that checks every inode
in DFS order, including which layer supplied it. Each timed sample compiles its matcher
before starting the clock, then calls `walk_serving_view` with default limits,
the shared matcher and a counting sink that discards each batch. Elapsed
wall time includes traversal, matching, path materialization and counting.
It excludes fixture setup, glob compilation, transport and output formatting.
Warm means a prior traversal of that layout in the same process. The test
makes no assumption that the entire database fits in redb's page cache.

The VFS did not start background workers or connect to services. The local
foreground payload-read and S3 fetch counters stayed zero. Prefetch queue
capacity stayed unchanged. Standalone searches also left the prefetcher's
tracked-directory count unchanged. Ordinary foreground readdir can record
directory adjacency, so the probe runs it last. These results cover local
metadata only. Mounted adapters, IPC and client output, cold starts, native
macOS and Windows performance remain unmeasured.
