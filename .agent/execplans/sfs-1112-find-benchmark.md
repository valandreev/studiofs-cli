# Measure Find at the one-million-path limit

Maintain this living plan under [PLANS.md](../PLANS.md).

## Purpose / Big Picture

Measure whether a warm local metadata search finishes within five seconds
and how one and two searches affect foreground metadata calls. A developer
can reproduce the measurements without a mount, network or real volume.

## Progress

- [x] 2026-12-27 10:21 UTC. Read SFS-1112 and checked the accepted walker at 6fe72e75.
- [x] 2026-12-27 10:26 UTC. Verified the 1,000-path fixture on both layers.
- [ ] Run the committed probe and inspect any target miss.
- [ ] Record repeatable evidence and limitations in docs/perf.

## Surprises & Discoveries

The default limit includes the root. The large test must visit precisely
one million paths and reach end of input, which it checks independently
of how many paths reach the sink.

## Decision Log

Use a manual ignored test beside the walker, with a small regular test of
the same generator. This accesses the existing unstarted VFS fixture and
read counters without adding a benchmarking API to production.

## Outcomes & Retrospective

The initial no-op seeder produced one visit and zero hits, failing the
scaled shape check. The real event seeder passed with 1,000 visits and
10 DPX hits before and after 275 replacements. The same smoke test
also covers the no-hit matcher and all-hit subtree. Keep raw logs under
target/sfs-1112.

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

Initial plan written before fixture implementation to separate data
generation, measurement and any evidence-driven optimization.
