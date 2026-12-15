# Guard shared mounts and report rolling upgrade readiness

Maintain this living ExecPlan under .agent/PLANS.md.

## Purpose / Big Picture

Refuse unreadable shared volumes before mount, snapshot mount or discovery can write. Keep readable volumes available when only publication is fenced. Show operators whether the oldest supported writer can still work.

## Progress

- [x] (2026-12-15) Restored epoch-zero publication sessions for format 5 and 6 adoption. All four failing PostgreSQL regressions passed. Format 7 still requires policy. Verified the Valkey initialization fields against tags v0.2.7 and v0.2.8 before completing the mock head.
- [x] (2026-12-15) Both compatibility and mupdate dry runs require Redis writer admission for readiness. Read-only and unsupported servers block upgrades. Missing or inconclusive probes leave readiness unknown.
- [x] (2026-12-15) Moved replay resets, visibility filtering, publication fencing and fresh-client persistence after controller admission and before startup validation or catch-up. The refused repair fixture previously reset cursor 42 to 0.
- [x] (2026-12-15 02:15Z) Verified the access contract, shared adapters and deferred startup on acc45fe58.
- [x] (2026-12-15 02:32Z) Gated cold opens and discovery. PostgreSQL and Valkey live refusal tests passed. Added a running outage regression.
- [x] (2026-12-15 02:33Z) Added readiness and an isolated negative mount probe. The focused CLI filter passed 34 tests.
- [x] (2026-12-15 02:40Z) Completed focused gates. Mixed run sfs983-mixed passed preflight, two-way writes and replay, then exposed DatabaseClosed on unclean cache restart.
- [x] (2026-12-15 02:41Z) Reproduced the unclean failure in the baseline cache fixture. Retained the redb owner through revision inspection. All five fixture tests passed with pending uploads preserved.
- [x] (2026-12-15 02:44Z) Mixed run sfs983-mixed-r2 on 561ac683c passed all four cells with no skips. Runner cleanup passed.
- [x] (2026-12-15) Rebased onto the mupdate split and Jiff. Focused tests, live PostgreSQL and Valkey admission tests, and mixed run sfs983-mixed-r4 passed.

## Surprises & Discoveries

A cold mount already needs positive UUID proof in crates/studiofs-meta/src/mount_access.rs. Only running mounts tolerate outages. The deferred path skipped the schema check after that proof.

## Decision Log

2026-12-15, implementation agent. Reuse the operation evaluator and remote deadlines. Keep replay deferred and preserve the 0.2.8 access gate. Only Valkey format 7 with epoch zero and write requirement one permits an absent policy.

## Context and Orientation

crates/studiofs-meta/src/pg_engine.rs opens both adapters. Its shared_backend.rs selects the controller. The CLI opens the same source for snapshot mounts. Checkpoint discovery is implemented in pg_engine/admin.rs and redis_engine/metadata_admin.rs under the same crate.

## Plan of Work

Check layout, format and policy before allocator setup. Share the PostgreSQL component probe with discovery and validate Valkey metadata before pinning. In crates/studiofs/src/cli check cache compatibility before marker creation and extend compatibility.rs to evaluate both supported profiles with bounded cache counters. Extend the mixed release runner.

## Concrete Steps

From the repository root use Rust 1.95 and a worktree-local target. Run cargo test -p studiofs-meta --features redis --lib mount_access_redis_, cargo test -p studiofs --bin studiofs compatibility_report_ and cargo run -p studiofs-e2e -- list. Exercise the ignored admission tests against configured isolated test volumes only.

## Validation and Acceptance

Expect nonzero passing filters, unchanged journals on refusal, readable but fenced writers and no ready verdict without publication and checkpoint evidence. Run the mixed baseline matrix on a clean commit with a native mount driver.

## Idempotence and Recovery

Rerun focused tests with fresh temporary roots. Keep existing client data on refusal and preserve matrix artifacts. No format changes or migrations.

## Interfaces and Dependencies

Reuse VolumeProtocol::check_operations_with_client, ClientCapabilities::for_backend and CacheIndex::read_status. No new service or wire format.

## Outcomes & Retrospective

PostgreSQL initially admitted a missing policy in deferred mode. The same regression now accepts baseline and maintenance-only mounts, fences write-incompatible mounts and refuses missing policy, read-incompatible and damaged schemas. The Valkey regression covers discovery and admission. Missing counters and ambiguous stage directories cannot establish readiness.

## Artifacts and Notes

An unclean redb index requires the exclusive database to outlive the format check. The first matrix run and the focused regression both exposed the dropped owner. Revision 3 records the repair. Revision 4 records the Windows rerun against published 0.2.5. The negative mount probe refused the damaged schema. Both clients exchanged writes, bootstrapped, replayed and converged. Readiness remained unknown for a missing index or unverified staging contents, as required. Revision 5 treats empty upload shard directories as clean, so the matrix now requires ready after publication. It also follows the rebase onto the mupdate command split: a pre-baseline volume is sent only to the 0.2.5 binary. Run sfs983-mixed-r4 on e327a80c8 passed.

The runner lists scenario 53 for the mixed release matrix. Revision 1 records the corrected access contract. Revision 2 records implementation and live evidence, including the failure before correction. Reproduce the mounted run with `py -3 tools/test_successor/run_compat_matrix.py --mixed-baseline-workspace --run-id sfs983-mixed-r2 --retain always` using a fresh run ID. Use cargo test -p studiofs-meta --lib deferred_mount_admission_checks_policy_before_local_writes -- --ignored to reproduce the six PostgreSQL cases and cargo test -p studiofs-meta --features redis --test redis_mount_live redis_mount_admission_and_discovery -- --ignored for Valkey.
