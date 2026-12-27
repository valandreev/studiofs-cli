# Measure Find at the one-million-path limit

Maintain this living plan under [PLANS.md](../PLANS.md).

## Purpose / Big Picture

Measure whether a warm local metadata search finishes within five seconds
and how one and two searches affect foreground metadata calls. A developer
can reproduce the measurements without a mount, network or real volume.

## Progress

- [x] 2026-12-27 10:21 UTC. Read SFS-1112 and checked the accepted walker at 6fe72e75.
- [x] 2026-12-27 10:26 UTC. Verified the 1,000-path fixture on both layers.
- [x] 2026-12-27 10:39 UTC. Ran the probe at cd61cbf4a. All warm walks met the target.
- [x] 2026-12-27 10:40 UTC. Checked the first log and drafted the results.
- [x] 2026-12-27 10:42 UTC. Reproduced cold ACL and stale trial state in the original foreground setup. Verified repeatable ACL hits and attribute misses on the small fixture.
- [x] 2026-12-27 10:55 UTC. Reseeded the tree and ran only the corrected foreground comparison at 16d752f4c.
- [x] 2026-12-27 10:56 UTC. Recorded both commits, measurements and limitations in docs/perf.

## Surprises & Discoveries

The default limit includes the root. The large test must visit precisely
one million paths and reach end of input, which it checks independently
of how many paths reach the sink.

The initial foreground trial warmed only the readdir sequence. The other
sequence had no effective ACLs cached, then retained ACLs across trials.
Its attribute cache uses a one-second TTL. A focused test first failed
with a cold ACL and then, after a preceding getattr, with a warm attribute.

## Decision Log

Use a manual ignored test beside the walker, with a small regular test of
the same generator. This accesses the existing unstarted VFS fixture and
read counters without adding a benchmarking API to production.

Use one explicit foreground cache state. Warm both sequences with readdir,
invalidate attributes of the second one, and never repeat a frame within
a trial. Require 32 misses and zero hits per group. The first run removed
its disposable database, so the corrected probe reseeds the same fixture
and skips the standalone timing and width probes.

## Outcomes & Retrospective

The initial no-op seeder produced one visit and zero hits, failing the
scaled shape check. The real event seeder passed with 1,000 visits and
10 DPX hits before and after 275 replacements. The same smoke test
also covers the no-hit matcher and all-hit subtree. Keep raw logs under
target/sfs-1112.

At cd61cbf4a, 20 standalone and nine loaded full walks passed, plus
four all-match width checks. The slowest standalone walk took 1.209 s.
No optimization was warranted. The first baseline getattr round had higher
latency than the other two, and the loaded readdir tails have few samples.
The [performance note](../../docs/perf/sfs-1112-find-benchmark.md)
keeps the first standalone and width measurements. The corrected run at
16d752f4c measured zero attribute cache hits and 25,472 misses. All nine
loaded walks completed with 10,000 matches and a million predicate calls.
The rerun used the same generator and verified 299,975 replacement inodes.

## Context and Orientation

The walker in crates/studiofs-vfs/src/vfs/find.rs enumerates a serving view
of local redb, including overlay changes to a base namespace. A batch ends
after 4096 rows, a time limit, or a path-byte limit. The test harness can
seed the two metadata layers with replica events on a disposable database.

## Plan of Work

Seed a nested tree of frame sequences, walk it warm with zero and one
percent matches, replace about thirty percent of the files in the overlay
and repeat. Check sink size and process high water at different widths.
Time foreground getattr and readdir calls during actual overlap with workers.
If the target is missed, isolate costs before considering any product change.

## Concrete Steps

Run cargo test -p studiofs-vfs --lib vfs::find::benchmark::fixture_counts
at the repository root. Run the ignored million-path test in release mode
on an otherwise idle build target. See the resulting performance note for
the precise invocation, host and sample data.

## Validation and Acceptance

Verify visits, emitted matches, overlay identities, lack of truncation and
payload activity. Report sample counts, median and spread, p50 and p99,
memory boundaries and the measured commit. Check formatting, VFS compilation,
strict Clippy, adjacent walker tests and the final diff.

## Idempotence and Recovery

Each run uses its own target temporary directory. After an interruption
retain failed logs separately, then rerun from a new fixture.

## Artifacts and Notes

Only the harness and performance note belong in source control along with
this plan. Raw measurements stay in the ignored target directory.

## Interfaces and Dependencies

Use the existing FindFilters matcher and StudioVfs::walk_serving_view.
Use Linux process statistics for peak RSS and standard Rust timing.
No additional dependencies.

The initial plan separated generation and measurement from any optimization.
The original run needed no product optimization. Formatting, VFS check and all-target strict Clippy passed.
The focused Find suite passed 35 tests in each profile on the original
commit and 36 in each after correction. Both ignored probes ran separately
and passed once each, the full probe before correction and only the
foreground probe afterward.
