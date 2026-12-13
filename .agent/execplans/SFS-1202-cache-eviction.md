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

Keep the legacy access order readable by older clients. Track eviction eligibility separately. Use actual deletion results and fence both descriptor families. Bound eviction by its initial highest sequence to guarantee termination. Reconcile the derived table on writable open because an older client can finish an upload without advancing access order. Keep partial-write cleanup local and give completed staged entries ownership until rename.

## Steps and validation

From the repository root run cargo test -p studiofs-cache --lib sfs1202 before and after changing payload_store.rs, payload_index.rs and runtime.rs. Expect stale admission, leaked temp files, dirty scanning and missed reclamation to fail first and then pass. Run focused related tests, cargo fmt --check -p studiofs-cache, cargo check -p studiofs-cache, cargo clippy -p studiofs-cache --all-targets -- -D warnings and git diff --check. Tests use disposable cache roots and can be repeated without recovery.

## Outcomes & Retrospective

Five initial regressions failed before correction. The final focused selection passed 54 tests, including nine SFS-1202 cases and the reservation, recovery, descriptor, compatibility and pressure regressions. The crate format check, check, Clippy with warnings denied and diff check passed on Windows with a worktree-local target.

A temporary integration probe compiled the index module from git tag v0.2.7 against the workspace dependencies. It created dirty and uploaded entries, reopened with current code, touched a candidate, reopened with the old module to publish and remove, then confirmed the current candidate and accounting. This covers sequential index use only. The probe was removed. No mounted clients, full suites or real disk exhaustion were exercised.

Revision after testing: a scan over all payload rows exposed an unrelated malformed unlinked row in the SFS-1141 rollback fixture. Reconciliation now follows the legacy tracked order and writes only differences, preserving that fixture and rollback compatibility. Writable open still reads tracked rows, with no startup benchmark performed.
