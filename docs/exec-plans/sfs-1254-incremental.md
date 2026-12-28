# Incremental logical observations

## Goal and plan

Carry immutable provider evidence across pauses and foreground changes. Keep dispatch conditional on current ownership, current policy, a fresh provider check and a short lease fence. Never grant savings for requests, expiry or withdrawn tags.

- [x] Reproduce loss of observation progress across changed cuts and the bypass of journal settlement.
- [x] Persist bounded pages of settled observations locally. Check scope, identity, history and time independently of the serving cut.
- [x] Verify progress during peer publications, pause, takeover and late recovery. Measure remaining controller traversal costs before deployment.

## Baseline

The [paged sweep](sfs-1254-pages.md) passed focused review for bounded safety only. The additional automatic and shared controls timed out on the reused provider during PostgreSQL transition, then passed on fresh isolated projects in 69.12 seconds (target/pagectrl035/controls.log). Both XML controls were unchanged.

## Decisions

Assume the same immutable key namespace, complete journal and exclusive control of automatic lifecycle and restore since bootstrap as in the [worker contract](sfs-1254-loop.md). A clock or storage rollback, out-of-band change to the object namespace, loss of control history, or provider administration outside that contract requires requalification and discarding the disposable cache. There is no mount activation here.

The [local cache](../../crates/studiofs-meta/src/tier/observations.rs) binds its filename to a digest of deployment, prefix, volume, tag and mapping. Its independent redb file lives beside the local metadata, outside dumps and checkpoints. Each transaction persists at most 32 settled HEAD results. Completed pages survive an abandoned sweep. Opening the file concurrently fails closed. Losing the file requires new probes. It contains no payloads, URLs or secrets.

The [worker](../../crates/studiofs-vfs/src/vfs/tier/cycle.rs) reuses a STANDARD observation only without a receipt or active operation. A remote observation additionally needs the exact settled selection identity, binding and length. Neither authority nor observation time is renewed by a hit. Cache reuse stops at 12 hours. This is a refresh policy chosen for an immutable deployment, not a provider guarantee. At 24 hours from the oldest contributing observation, or a contributing temporary restore deadline if earlier, the aggregate cannot dispatch. A 15-second timeout applies independently to each observation page and final dispatch. Deadline passage grants no savings. Pending, withdrawn and restored keys always require new observations. Failed probes invalidate the decision. Missing evidence never grants remote credit. A fresh authenticated payload inspection must match the selected observation's canonical binding and length before a new intent. The worker continues to check live ownership, generation, snapshot, policy and lease.

After the graph walk, a [bounded replay](../../crates/studiofs-meta/src/pg_engine/tier_reference.rs) can advance the cut across ordinary writes. Both controllers retain closed object intervals. Count the union of old IDs and newly published IDs across the complete ordered tail. Deduplicate against the disk index and within the tail. New arrivals are never candidates in the current pass, even behind the cursor. Reserve their exact HEAD length as unknown. Keep the full reservation inside the 10% uncertainty gate. Revalidate against the changed head before continuing. A direct attempt to settle an already journaled operation inline is refused.

## Reproduction and limitations

Run with two jobs and the same isolated [fixture setup](sfs-1253-dispatch.md). No administrative configuration changes.

```sh
cargo test -p studiofs --test tier_live -- --ignored tier_pages tier_live_automatic tier_live_shared_reference --nocapture --test-threads=1
cargo test -p studiofs-vfs --lib -- vfs::tier::cycle vfs::tier::budget
cargo test -p studiofs-meta --features redis --test pg_engine_test_layout --test tier_policy
cargo test -p studiofs-meta --features redis --lib -- tier::
```

Under target/inc035 the initial failures reproduced direct settlement bypass (red.log), loss of all observations on namespace mutations (age-red.log), and a stale cut on peer publication (tail-red.log). A cache test also rejected a helper that omitted the receipt object ID comparison (cache-red.log). In tail-green.log a real PostgreSQL checkpoint advanced the retained floor from 43 to 44 during the pause. The resulting replay gap stopped dispatch. In tail-earlier.log both controllers passed when the pause preceded publication and the tail was available. The pause ages observations only. Replication is checked by synced committed size and version. No provider clock, lifecycle deadline or expiry was simulated.

This is a bounded progress proof. The controller graph itself still needs a stable discovery cut. Replay is limited to 32 complete batches, one MiB and 32 new unique keys from that cut. Unsupported events, pruned history or a busy cut require a new metadata scan with reusable HEAD pages. The worker still walks the disk index per decision and requalifies settled selections. It does not yet maintain a persistent aggregate, rotate cold receipts independently or prune local records with GC. Sustained multi-TB convergence and storage bounds over indefinite churn remain unqualified. A million keys refreshed every 12 hours require at least 46.3 HEAD requests per second for two layouts before retries or extra checks. No throughput assumption grants eligibility. The next performance gate needs a controller-maintained change cursor that survives compaction or a consistently readable inventory snapshot plus pinned tail, with incremental aggregate updates. Avoid extending serving replay retention just for a budget worker without a separate cost and failure review.

## Final focused validation

The final isolated rerun in target/incfinal035 passed five live tests on both PostgreSQL and Valkey with the local RustFS 1.1.0 pair (live.log, 147.99 seconds). Both controllers advanced from 43 to 44 after 16 seconds and one new peer payload published behind the cursor. Thirty-six pre-existing keys contributed 16,164 logical hot bytes. The new key contributed 449 unknown bytes and remained unselected. The worker dispatched the oldest eligible original key. In the restart test, 31 of the first 32 observations survived three discarded cuts. The outstanding key was observed anew. Two pending keys reserved 898 bytes with zero remote credit at takeover, then the independent per-key fixture checks matched 15,715 hot and 449 remote, with no unknown or pending bytes.

Seven budget and worker tests, six layout tests, twelve policy tests and three metadata unit tests passed (unit.log, layout.log and meta.log). Formatting, cargo check and all-target Clippy with warnings denied passed in target/inc035/gate.log. Lifecycle and versioning XML hashes stayed unchanged in both projects. IDs and cleanup evidence are in ids.log, headers.log and cleanup.log per fixture.
