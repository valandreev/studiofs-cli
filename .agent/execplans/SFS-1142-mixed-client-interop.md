# Validate mixed 0.2.5 and 0.2.6 mounts

This ExecPlan is maintained under `.agent/PLANS.md`. Keep Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective current.

## Purpose / Big Picture

Operators should be able to roll out StudioFS 0.2.6 alongside 0.2.5 on an existing volume. Run the forward-compatibility matrix with a published 0.2.5 executable and the current 0.2.6 build to verify that both can still write and see each other's data, including after a restart.

## Progress

- [x] (2026-11-30) Inspected the matrix, compared version identities, and verified the macOS release archive against its published SHA-256.
- [x] (2026-11-30) Implemented the released pair, retained tree evidence, and added a report validation test.
- [x] (2026-11-30) The macFUSE run `sfs-1142-matrix-r2` passed all four cells with ten operations. Updated operator and release guidance.
- [ ] Verify the final committed revision and record its artifact paths and hashes.

## Surprises & Discoveries

The ordinary matrix builds its two executables from the same checkout, so its baseline would now also be 0.2.6. The published v0.2.5 lock pins redb 4.4.0. The candidate lock also retains redb 4.4.0 for fixture tests, while the production cache resolves redb 5.0.0. A marker payload is stored as three independently encoded
S3 fragments. The first run passed preflight and both read-write directions
then returned S3 `NoSuchKey` because inspection used the legacy whole-object
path. The second run inspected all three fragments at their canonical keys.

## Decision Log

2026-11-30. Use a dedicated mode of the existing registered scenario. Its disposable Compose database starts with the released baseline, before any synthetic migrations can alter the service. Use separate local metadata and cache roots per mount.

## Outcomes & Retrospective

The first successful native run used Apple-silicon macOS with macFUSE,
PostgreSQL and RustFS within the runner's disposable Compose project. It
verified ten operations across four cells.

## Context and Orientation

`tools/test_successor/run_compat_matrix.py` builds the binaries and launches `mounted-forward-compat-matrix`. The scenario in `crates/studiofs-e2e/src/scenario/workloads/forward_compat_matrix.rs` owns client lifecycle, bounded polling and artifact reporting. PostgreSQL holds the shared event log and checkpoints. A checkpoint is a serialized copy of serving metadata that a fresh client can load even after the original events have been pruned. RustFS supplies shared S3 payload storage. Local redb holds each client's own metadata and pending changes.

## Plan of Work

Add the published v0.2.5 archives to the wrapper's digest table. Wire the released pair into the registered scenario and report the archive and executable hashes, source revision, redb resolution and Compose configuration. Initialize the shared volume using 0.2.5. On stopped caches, check `compatibility` and `upgrade --dry-run`. Exercise writes and deletes in both directions, force a fresh checkpoint load and a warm event replay in each direction, then stop publication services and verify that each restarted writer publishes its previously local bytes. Compare the mounted trees and the before/after volume format, schema and policy.

## Concrete Steps

Run from the repository root.

    cargo fmt --all
    cargo check --locked -p studiofs-e2e
    cargo clippy --locked -p studiofs-e2e --all-targets -- -D warnings
    cargo test --locked -p studiofs-e2e forward_compat_matrix
    git diff --check
    python3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs-1142-matrix --retain always

## Validation and Acceptance

The focused tests must discover and pass matrix report tests. The mounted command must return success and publish a matrix with the 0.2.5/0.2.6 pair and a nonzero count of passed cells. A blocked preflight alone provides no mounted coverage.

## Idempotence and Recovery

Run with a fresh ID each time. Use the wrapper's disposable Compose project and its retained service diagnostics. Rebuild the candidate before a new run following product source changes.

## Artifacts and Notes

Look under `target/e2e-runs/<run-id>/` for the run report, Compose settings and `artifacts/scenarios/mounted-forward-compat-matrix/forward-compat-matrix.json`.

## Interfaces and Dependencies

The wrapper keeps the existing scenario ID and publishes the released pair in `pairs`. No new runtime dependencies are needed. The native host needs macFUSE, FUSE, or WinFSP and local Docker Compose.

2026-11-30. Initial plan records how release provenance differs from the synthetic matrix.

2026-11-30. Updated checkpoint evidence to use the real S3 fragment keys and
recorded the first passing macFUSE run.
