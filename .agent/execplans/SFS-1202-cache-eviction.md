# Keep local cache reads and eviction correct under interference

## Purpose and context

In crates/studiofs-cache/src, a miss opens a file outside the shard lock, an eviction scan precedes the mutation stripe, and worker staging precedes the recovery intent. These gaps can leave stale reads, false capacity failures or unowned temporary files.

## Progress

- [x] Trace remove, rollback, candidate scans and staging.
- [x] Reproduce each gap and implement the fixes.
- [x] Verify the focused tests, format, check and Clippy.

## Surprises & Discoveries

Physical pressure has a separate bounded scan with a cursor over all tracked rows. Preserve its contract.

## Decision Log

Keep the legacy access order readable by older clients. Track eviction eligibility separately. Use actual deletion results and fence both descriptor families. Bound eviction by its initial highest sequence to guarantee termination. Reconcile on initial build and after a legacy writable open. Older clients can finish uploads without advancing access order. Keep partial-write cleanup local and give completed staged entries ownership until rename.

## Steps and validation

From the repository root run cargo test -p studiofs-cache --lib sfs1202 before and after changing payload_store.rs, payload_index.rs and runtime.rs. Expect stale admission, leaked temp files, dirty scanning and missed reclamation to fail first and then pass. Run focused related tests, cargo fmt --check -p studiofs-cache, cargo check -p studiofs-cache, cargo clippy -p studiofs-cache --all-targets -- -D warnings and git diff --check. Tests use disposable cache roots and can be repeated without recovery.

## Outcomes & Retrospective

Five initial regressions failed before correction. The final focused selection passed 54 tests, including nine SFS-1202 cases and the reservation, recovery, descriptor, compatibility and pressure regressions. The crate format check, check, Clippy with warnings denied and diff check passed on Windows with a worktree-local target.

A temporary integration probe compiled the index module from git tag v0.2.7 against the workspace dependencies. It created dirty and uploaded entries, reopened with current code, touched a candidate, reopened with the old module to publish and remove, then confirmed the current candidate and accounting. This covers sequential index use only. The probe was removed. No mounted clients, full suites or real disk exhaustion were exercised.

Revision after testing: a scan over all payload rows exposed an unrelated malformed unlinked row in the SFS-1141 rollback fixture. Reconciliation now follows the legacy tracked order and writes only differences, preserving that fixture and rollback compatibility. Writable open still reads tracked rows, with no startup benchmark performed.

## P2 follow-up - writable restart cost

- [x] Count schema row visits on a normal reopen. The focused test failed with 65 visits and now passes with zero.
- [x] Check legacy writers and cover upgrade, downgrade, zero-byte eligibility, removal and re-upgrade.

The earlier unconditional scan is superseded. Tags v0.2.5 through v0.2.7 all commit the scratch migration flag as one on writable open when it is zero. Use zero plus a reserved readiness row in the derived table to identify a current index. Both are committed with reconciliation. This costs one scratch pass on the first downgrade and one tracked pass on re-upgrade, with no extra per-object writes. Aggregate counters alone cannot detect mark_uploaded on a zero-byte uploaded but ineligible row.

A temporary probe compiled the v0.2.7 index source from the tag with workspace dependencies. It created three zero-byte rows, upgraded and touched a candidate, downgraded to mark an already uploaded row eligible, upgraded to verify order, then downgraded again to publish a dirty row and remove a candidate. The final upgrade returned exactly two links in order. The probe passed and was removed. Focused tests cover physical-pressure paging and the malformed unlinked rollback fixture. No mounted test or wall-clock benchmark was run.

## Review follow-up on the reserved sequence

Simulating a non-scratch row with no access sequence reproduced a collision during upload completion. Object 42 replaced the readiness value of 1. Both indexes now use the same stored sequence check, and reconciliation copies only matching links. The regression checks the marker and confirms a later touch restores normal eviction eligibility.
