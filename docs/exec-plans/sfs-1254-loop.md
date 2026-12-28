# Bounded automatic volume feedback

## Purpose and plan

Run one explicitly enabled background cycle on a qualified small volume. Keep all work off foreground paths. Require the trusted reachability bootstrap and provider exclusivity in [dispatch](sfs-1253-dispatch.md). Use current and historical controller keys, reject partial coverage, observe canonical encoded lengths, and reserve uncertain or unfinished work. Persist settlement before admitting another selection.

## Progress

- [x] Prove over-band and takeover behavior with isolated controllers and RustFS.
- [x] Implement bounded controller inventory, HEAD observations and durable feedback.
- [x] Verify protected files, interruption, recovery, convergence and idle decisions.

## Decisions and validation

Use two build jobs and isolated target/loop035 projects. Test through tier_live before and after changes. Do not infer physical capacity, heat or restore expiry. Retain the existing pending slot after ambiguous provider results. Stop on oversize inventory. No mounted enablement until demand, scale and provider readiness are qualified.

## Discoveries and outcome

The live fixture reproduced missing selection, premature termination after one pass and combined pending/unknown reporting. The cut regression also caught accepting unrelated head movement. See the evidence below.

## Control and accounting contract

The lease owner calls the background [batch](../../crates/studiofs-vfs/src/vfs/tier/cycle.rs) with the claim receipt. No candidate, byte estimate or drain allowance is supplied by the operator. The caller remains responsible for operator qualification, mount lifetime, renewed claim after settings changes and release. A batch stops on a quiet cut, error, cancellation between steps or twelve passes paced two seconds apart. It never spawns a detached task. Each pass has a 15-second freshness budget and at most one authenticated worker step on a payload of at most 8 MiB encoded. Synchronous controller operations retain their own transport deadlines. This budget is not a real-time callback guarantee.

The existing reachability ledger is authoritative only after trusted bootstrap. PostgreSQL limits raw current edges and intervals before materialization. Valkey checks hash cardinalities before fetching field names and verifies refcounts inside a read-only script. Both require matching open and current sets. Refuse more than 32 live edges, 32 unique keys including history and outstanding work, 64 PostgreSQL intervals or any trash authority. Closed intervals and aliases cannot authorize a selection. A missing historical key, oversize inventory or failed HEAD stops the pass. Historical rows may outlive actual retention. This first small-volume implementation cannot handle an ordinary multi-TB namespace. It needs a paged ledger and incremental invalidation before general activation.

Each original ID costs two logical HEADs, checking both legacy and fragment spellings. No bucket LIST or inventory payload GET. An exact single layout supplies encoded length. Pending work is reserved in full even if the provider already reports the named class. Only settled, identity-bound receipts and fresh matching HEAD observations get remote credit. Temporary returns are charged until their evidence is uncertain, then remain reserved including after disappearance of the restore header. Untracked transitions are unknown. Decisions use the oldest observation window and the shared cut. Settings changes fence the claim. A version-four optional control envelope carries bounded receipts and drain continuation through the same conditional metadata event as slot retirement. No stale estimate survives a restart.

A newly protected settled selection takes priority over another demotion. The existing worker rechecks the original identity, withdraws only its tag and calls native temporary restore when the upper estimate including that reservation fits the high band. If protection consumes all room the single slot can remain blocked. No provider action forces placement. The snapshot catalog can change without moving the publication head, so single-key qualification remains mandatory at dispatch. No GC or retention ownership changes.

Candidates are ranked by oldest published modification time with a stable object-ID tie break. This ranking is not foreground activity evidence. It is only appropriate to an explicitly qualified idle workload. Shared demand, playback protection, persistent scheduling, automatic renewal and mounted activation remain follow-ups. A target alone never enables this worker.

## Live evidence

Use the [dispatch reproduction](sfs-1253-dispatch.md) with a fresh loopback controller pair and a disposable RustFS 1.1.0 pair. Invoke the dedicated fixture with two build jobs.

```sh
cargo test -p studiofs --test tier_live -- --ignored tier_live_automatic --nocapture --test-threads=1
cargo test -p studiofs-vfs --lib -- vfs::tier::
```

The test tracks each object's actual conditional creation receipt. At quiet cuts it independently checks every original provider key, class, tag and restore state against the expected fixture indexes and sums the PUT lengths. It never derives its reference total from the inventory or budget classifier. Each of ten nested payloads encoded to 449 bytes. Both controllers measured 4,490 hot bytes before selection. A loopback connection failure left the slot intact. A second coordinator took over and reached the 3,592-byte target. The explicit hot neighbor was skipped. The next quiet pass did not change the metadata cut. An intervening peer hot edit rejected the stale local view. With room increased to 4,041 bytes, the next batch withdrew only the owned tag and observed native one-day restoration. Full decoded bytes and a range matched.

The test then lowered the target to 3,592 bytes. While a different selection was still durable and unacknowledged, the fixture requested a three-day native renewal of the already charged hot key and waited for its observed deadline to advance. After another coordinator handoff both controllers reported 3,592 hot, 449 confirmed remote, 449 pending and zero unknown bytes. Refresh was required. The pending key earned no credit until settlement. The quiet pass again matched the per-key reference. A new snapshot with a lower target constrained further drain. This proves a controller handoff with mixed provider evidence. It does not establish process-kill recovery, a guaranteed internal RustFS queue order, simultaneous coordinator mutations or physical cleanup at expiry.

The initial live commands failed one focused test each. See target/loop035/red.log (empty selection), batch-red.log (single step left 449 bytes pending), mix-red.log (undifferentiated reservation), and cut-red.log (an unrelated head advance). Intermediate evidence is in green.log, batch-green.log and mixed.log. The seven-case run passed on both controllers before the extra cut guard. The final automatic rerun uses final.log and the focused budget and guard checks use vfs.log. Logs remain in the isolated test directory.

A slower provider run returned the old generic Stale from the batch helper (batch-limit.log). That result could not distinguish lost authority from the twelve-pass bound. BatchPending now signals only a bounded pass limit. The fixture validates the claim and durable progress, then starts a fresh batch under a 90-second outer deadline only on that outcome. Lost authority, provider errors and stale cuts are never retried by this helper.

Focused controls used the dispatch plan's metadata intent, policy, PostgreSQL layout and data adapter commands. Twenty metadata and five adapter controls passed with one ignored adapter fixture. The six VFS feedback and cut tests passed before the batch error split. The test harness uses the loopback endpoint with port zero to check a refused provider connection. Independent per-key sums use the provider adapter's original-key observations and fixture PUT sizes, without sharing the automatic feedback classifier or receipt ledger.

The long run in lease-red.log resumed a pending selection at cut 20 and settled at cut 21. A subsequent step lost authority. The diagnostic fixture used background_poll=false, which also disables the 30-second lease renewal worker (see [engine startup](../../crates/studiofs-meta/src/pg_engine.rs)). Automatic clients now use normal background renewal. The race fixtures still control replay explicitly. The test rejects the old cut both immediately after a peer edit and after synchronization, independent of background replay timing. Never bypass lease failure or lengthen a lease to accommodate slow lifecycle work.

Final automatic rerun passed in 89.81 seconds. PostgreSQL resumed with Select at cut 20. Valkey reached the limit just after settlement at cut 21, then reobserved. Both reached the same per-key reference totals. Lifecycle and versioning hashes remained unchanged. See final.log, headers.log, ids.log, cleanup.log, final-gate.log and fixture-clippy.log under target/loop035. Only the disposable projects were removed.
