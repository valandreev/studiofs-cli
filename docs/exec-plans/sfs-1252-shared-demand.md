# Share selected foreground ranges across clients

Maintain this plan per .agent/PLANS.md.

## Purpose / Big Picture

A trusted coordinator can ask whether peers repeatedly used a specific immutable
range. It cannot infer coldness or initiate movement from this evidence.

## Progress

- [x] 2026-12-28 10:36 UTC verified clean base 6e89984c7 and observer ancestry.
- [x] 2026-12-28 10:42 UTC verified scan, decay and expiry after initial zero-row failure.
- [x] 2026-12-28 10:44 UTC six focused tests passed including both services.
- [x] 2026-12-28 10:45 UTC completed 27 timing processes. Review follows commit.
- [x] 2026-12-28 10:51 UTC checked idle publication, fixed lint and reran controller tests.

## Surprises & Discoveries

ResolvedSliceSpan supplies immutable object identity and a clipped offset.
A prepared file epoch can disagree with the actual returned segment.

## Decision Log

Use the immutable object as the read generation and scope accepted write
epochs to a random observer incarnation. Use a separate opt-in feature and
caller-driven publication to keep controller work outside mounted IO.

## Context and Orientation

crates/studiofs-vfs/src/vfs/read_path.rs admits assembled base bytes.
crates/studiofs-vfs/src/vfs/sync_ops.rs admits matched handle writes.
Keep their checks and the local table in demand.rs intact. Add a separate
bounded range table and controller adapters in demand/shared.

## Plan of Work

First compare exact ranges and expire evidence in a local test. Then exchange
replacement snapshots using controller time and conditional writes so late
retries cannot increment counts. Finally measure resident handle reads and
writes and verify exclusion controls.

## Concrete Steps

From the repository root use CARGO_BUILD_JOBS=2 and set CARGO_PROFILE_TEST_DEBUG
and CARGO_PROFILE_DEV_DEBUG to 0. Run cargo test -p studiofs-vfs --lib
--features shared-demand demand:: and the focused ignored controller test
against loopback containers. Run cargo check and clippy for the same crate.

## Validation and Acceptance

Repeated reads should score above a continuous 500 GiB scan. Replay must
leave counts unchanged. Missing, expired and mismatched rows yield unknown.

## Idempotence and Recovery

Use random disposable volume identifiers and dedicated loopback ports.
Remove only the two fixtures started for this run. Retry a failed publication
by taking a fresh snapshot with the same observer.

## Interfaces and Dependencies

LocalDemand enables an optional reporter. A controller reads a bounded view
for point queries using caller-owned tokio-postgres or redis connections.

## Artifacts and Notes

Store compilation and timing logs under target/.

## Outcomes & Retrospective

Initial plan recorded before implementation. No tier or provider actions.

Revision at 10:44 UTC. The controller test failed at the missing commit
operation. A forced hash collision then retained one of two records. Split
the fixed table evenly across reads and writes. The synthetic scan initially
used the fixture inode number and selected its hot row in the assertion.
Use a separate synthetic inode to identify scan observations reliably.

Revision at 10:45 UTC. Both real controllers rejected stale commits and
preserved aggregate counts across connections. Nine rotating timing rounds
are recorded in docs/sfs-1252-shared-demand.md. This is advisory evidence
for exact mapped ranges. Native validation and policy integration remain
outside this experiment.

Revision at 10:51 UTC. The first independent review of 3da460d1d reported
no material findings. Clippy caught a test-only Duration import, now scoped
to tests. A further capacity check showed an idle publisher claimed a slot
with no evidence (five passed, one failed). Skip empty writes so an idle
reporter cannot renew a slot. The same six tests passed on PostgreSQL and
Valkey. The feature check and all-targets Clippy with warnings denied passed.
The final review follows the local fix commit.
