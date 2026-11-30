# Validate mixed 0.2.5 and 0.2.6 mounts

This ExecPlan is maintained under `.agent/PLANS.md`. Keep Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective current.

## Purpose / Big Picture

Operators should be able to roll out StudioFS 0.2.6 alongside 0.2.5 on a format-7 volume that 0.2.5 created. The matrix creates and populates that volume with 0.2.5 earlier in the same run. Run the forward-compatibility matrix with a published 0.2.5 executable and the current 0.2.6 build to verify that both can still write and see each other's data, including after a restart.

## Progress

- [x] (2026-11-30) Inspected the matrix, compared version identities, and verified the macOS release archive against its published SHA-256.
- [x] (2026-11-30) Implemented the released pair, retained tree evidence, and added a report validation test.
- [x] (2026-11-30) The macFUSE run `sfs-1142-matrix-r2` passed all four cells with ten operations. Updated operator and release guidance.
- [x] (2026-11-30 17:00Z) Verified the final committed code on macFUSE 5.5.0 and recorded exact binaries and artifacts.
- [x] (2026-11-30) Second review: the warm-replay gap now truncates, renames, unlinks and removes entries the peer already saw. The report records allowlisted client settings and the maintenance fault. Provenance failures name each check. Documented the rollback and payload-format scope.
- [x] (2026-11-30 17:21Z) The macFUSE run `sfs-1142-matrix-review2` from clean commit `6bbff079` passed four cells and ten operations.

## Surprises & Discoveries

The ordinary matrix builds its two executables from the same checkout, so its baseline would now also be 0.2.6. The published v0.2.5 lock pins redb 4.4.0. The candidate lock also retains redb 4.4.0 for fixture tests, while the production cache resolves redb 5.0.0. A marker payload is stored as three independently encoded
S3 fragments. The first run passed preflight and both read-write directions
then returned S3 `NoSuchKey` because inspection used the legacy whole-object
path. The second run inspected all three fragments at their canonical keys.

## Decision Log

2026-11-30. Review fixes: read each direction's checkpoint format from the
validated `metadata_state` checkpoint bytes, record the warm-replay event
types before pruning, reject a dirty candidate, require one non-dev redb 5.x
across workspace members via `cargo metadata`, and drop peer-absence checks
that ran while services were down.

2026-11-30. Second review fixes. Before the checkpoint, the writer creates a
gap directory with three files and an empty subdirectory. The warm peer must
see them before it stops. With checkpoint and prune cancelled, the writer
truncates one file, renames one, unlinks one and removes the subdirectory.
After remount, the peer must list the exact result. Validation requires
`add_entry`, `publish_regular_file_base_slices`, `set_attr`, `rename_entry`
and `remove_entry` (names from `MetaEvent::kind`). The report records only the
five allowlisted `fast_sync_env` overrides and the fault name and
description. DSNs and keys are never copied.

2026-11-30. Keep the STFS v2 marker check. `init` uses the default
compression policy, which is off. `precheck_fragment` in
`crates/studiofs-data/src/compression.rs` then stores every fragment raw as
STFS v2. The policy lists `payload.stfs.v3` as a required capability that
both releases support. This matrix does not write v3 objects;
`mounted-compression` covers v3.

2026-11-30. Scope rollback. The matrix runs mixed clients side by side, each
with its own cache. A client switches releases only on a fresh cache. It
never reopens a cache with the other release. Same-cache rollback is
SFS-1139's sequential Windows evidence and the redb 5 compaction fixture
tests (merge `0a078148`).

2026-11-30. Use a dedicated mode of the existing registered scenario. Its disposable Compose database starts with the released baseline, before any synthetic migrations can alter the service. Use separate local metadata and cache roots per mount.

## Outcomes & Retrospective

The second-review Apple-silicon macOS run `sfs-1142-matrix-review2` (clean
commit `6bbff079`) passed one registered scenario, four cells and ten
operations. Compose preflight and cleanup passed. Each warm-replay gap held
21 SFS-EVT v1 envelopes with no covering checkpoint. Across both directions,
the observed event types were `add_entry`, `publish_regular_file_base_slices`,
`remove_attr`, `remove_entry`, `rename_entry`, `set_attr` and `set_xattr`.
Each peer listed the truncated, renamed, unlinked and removed entries exactly
after remount. The format-4, schema-1 serving checkpoints were versions 19
and 25. The marker fragments were raw STFS v2 inside SFEC v1. The report
recorded the five `fast_sync_env` overrides, including
`STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG=1`, and the `checkpoint and prune
cancellation` fault. The final mounted trees converged on 13 entries with 11
file checksums. The candidate executable SHA-256 was
`c5d0a6866901b2be62772be6907e4f336c1c88061de8c06529e96a8bb6d33262` with redb
5.0.0. The published 0.2.5 executable was unchanged.

The earlier results below are from the first review.

The post-review Apple-silicon macOS run `sfs-1142-matrix-review` passed one
registered scenario, four cells and ten operations. Compose preflight and
cleanup passed. Both clients reported `compatible_rw` before and after
the workload. Schema components, policy requirements, both protocol epochs,
volume settings and encryption format were unchanged. Both versions published
SFS-EVT v1 (`add_entry`, `publish_regular_file_base_slices`, `set_attr` and
`set_xattr` in each warm-replay gap). The validated serving checkpoints
(versions 15 and 18) were format 4, schema 1, read from the checkpoint bytes
with no alternative encodings. Both versions wrote STFS v2 fragments sealed
with SFEC v1. The final mounted trees agreed on seven file
checksums. The run covers macFUSE 5.5.0. Linux FUSE, WinFSP and whole-machine
power loss remain outside this run's evidence.

### Residual risks

- The scenario trusts the wrapper-supplied published 0.2.5 executable. The
  wrapper verifies the archive SHA-256 and `BUILD-INFO.json`, but the Rust
  scenario does not pin the expected executable SHA-256 itself.
- The candidate is the workspace debug build. Release-profile and packaged
  verification belongs to SFS-1144, SFS-1145 and SFS-1146.
- The SFS-1019 `observe_protocol_state` helper still infers checkpoint format
  4 from a nonzero checkpoint version. Mixed mode no longer uses that value.

## Context and Orientation

`tools/test_successor/run_compat_matrix.py` builds the binaries and launches `mounted-forward-compat-matrix`. The scenario in `crates/studiofs-e2e/src/scenario/workloads/forward_compat_matrix.rs` owns client lifecycle, bounded polling and artifact reporting. PostgreSQL holds the shared event log and checkpoints. A checkpoint is a serialized copy of serving metadata that a fresh client can load even after the original events have been pruned. RustFS supplies shared S3 payload storage. Local redb holds each client's own metadata and pending changes.

## Plan of Work

Add the published v0.2.5 archives to the wrapper's digest table. Wire the released pair into the registered scenario and report the archive and executable hashes, source revision, redb resolution and Compose configuration. Initialize the shared volume using 0.2.5. On stopped caches, check `compatibility` and `upgrade --dry-run`. Exercise writes and deletes in both directions, force a fresh checkpoint load and a warm event replay in each direction, then stop publication services and verify that each restarted writer publishes its previously local bytes. Compare the mounted trees and the before/after volume format, schema and policy.

## Concrete Steps

Run from the repository root.

    cargo fmt --all
    cargo check --locked -p studiofs-e2e
    cargo clippy --locked -p studiofs-e2e --all-targets -- -D warnings
    cargo test --locked -p studiofs-e2e --lib forward_compat_matrix
    cargo test --locked -p studiofs-e2e --test runner_contract full_e2e_selects_every_registered_scenario
    python3 -B tools/test_successor/test_run_compat_matrix.py
    git diff --check
    python3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs-1142-matrix-review2 --retain always

## Validation and Acceptance

The final Rust matrix filter passed eleven tests. The runner contract filter
passed one test and the Python wrapper passed nine tests. Formatting,
`cargo check`, Clippy and `git diff --check` passed. The mounted command
returned success and retained one 0.2.5/0.2.6 pair with four passes and no
skips or failures.

## Idempotence and Recovery

Run with a fresh ID each time. Use the wrapper's disposable Compose project and its retained service diagnostics. Rebuild the candidate before a new run following product source changes.

## Artifacts and Notes

The artifacts are under `target/e2e-runs/sfs-1142-matrix-review2/`. Open
`report.json` for preflight, macFUSE version and cleanup details. Under
`artifacts/scenarios/mounted-forward-compat-matrix/`, compare
`forward-compat-matrix.json` and `mixed-release-final-tree.json`. The matrix
records the disposable Compose project and its PostgreSQL 18 Alpine,
RustFS and Toxiproxy image tags and allocated ports.

The published 0.2.5 executable uses redb 4.4.0 from tag commit
`c2ec4fed7b400b7e52e5634e4c1ba116f50db196`. Its executable SHA-256 is
`ce0cf7162ac776242e63eaf6c5599257b226d37d7890384edb94e292aad3fbd9`.
The production 0.2.6 executable uses redb 5.0.0 from clean commit
`6bbff07990ad6fa9c1037b2b06b490b4a5dea0fa`. Its executable SHA-256 is
`c5d0a6866901b2be62772be6907e4f336c1c88061de8c06529e96a8bb6d33262`.

## Interfaces and Dependencies

The wrapper keeps the existing scenario ID and publishes the released pair in `pairs`. No new runtime dependencies are needed. The native host needs macFUSE, FUSE, or WinFSP and local Docker Compose.

2026-11-30. Initial plan records how release provenance differs from the synthetic matrix.

2026-11-30. Updated checkpoint evidence to use the real S3 fragment keys and
recorded the first passing macFUSE run.

2026-11-30. Recorded final native acceptance and retained evidence from the clean candidate build.

2026-11-30. Applied review fixes and recorded the post-review run
`sfs-1142-matrix-review` from clean commit `41e65889`.

2026-11-30. Applied the second review and recorded run
`sfs-1142-matrix-review2` from clean commit `6bbff079`.
