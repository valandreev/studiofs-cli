# Inventory progress through ordinary peer publication

## Goal

Extend [incremental observations](sfs-1254-incremental.md) to the initial graph walk, short-lived coordinator retries and bounded cache retirement. No change to serving retention, format, demand or provider authority.

## Plan

- [x] Reproduce invalidation on new published keys during graph discovery.
- [x] Retain a bounded summary of committed replay only while needed. A gap, incompatible operation or incomplete graph must block dispatch.
- [x] Update the running aggregate across publication windows. Reuse it during serialized pending work only with fresh authority checks.
- [x] Bound retirement of disposable samples separately from payload GC. Recheck protection, replay and takeover with two controllers and local RustFS.

## Authority and progress

The serving checkpoint alone cannot establish historical object coverage. It also does not supply a stable ordered cursor over Valkey hashes. Keep the existing authoritative controller walk, and bridge small changes with the same complete decoded batches used by shared replay. There is no new checkpoint pin, prune delay, shared schema, writable controller script, remote foreground callback or extra old-client requirement.

A scan registers a weakly held, engine-local [replay window](../../crates/studiofs-meta/src/tier/tail.rs). An inactive engine does not project batches. While subscribed, projection is bounded by 32 batches and 4,096 event/chunk/slice records per page. Apply records a summary only after successful atomic replay. A nonblocking lock miss loses acceleration. It cannot advance authority. The last reader releases the window. Each of 128 slots holds at most 32 inode/object pairs. No names, raw events, object bytes or credentials are retained. Use the existing final-base-image fold per batch. A missing local interval must instead pass the bounded remote log continuity check. Gaps on both sources invalidate the walk. This optimization assumes the same continuous published volume identity as the existing controller lease.

Every extension checks the unchanged volume subject, exact controller head and live lease. Changed control records, removals, renames, isolated namespace operations or unrecognized events still fail closed. Limit each extension to 32 versions and 32 edge observations. An edge received during discovery joins the private disk index with forced protection regardless of cursor position. Valkey still compares the final distinct counts to the controller, including when additions arrive after its graph cursors. An arrival during HEAD accounting goes to a separate disk set, charged once as unknown regardless of ID order. Use the balance of the 32-probe page on the original cursor. A page saturated by 32 arrivals makes no original-cursor progress. Unbounded write rates are outside this proof.

One disposable cache retirement transaction checks at most 32 IDs per original observation page. Its high key and removals commit together and a short page wraps to the beginning. Only a sample absent from the completed graph can be removed. This never retires a provider object, pending operation or control receipt. It bounds work per page, not bytes on disk under arbitrary churn.

Within one 12-turn batch the elected worker can reuse the complete aggregate after its own fenced selection and settlement. A new selection transfers its full length from hot to pending. Only a fresh transition and committed settlement can move that reservation to remote. The pass skips objects it just settled. Reuse requires an unchanged sampled volume or the exact expected control advancement, with no other reservations, uncertain bytes, temporary deadline or deferred receipt checks. Any other cut requires new qualification. A changed claim, process loss or batch exit discards the in-memory aggregate. The successor checks authority from scratch and can reuse matching local HEAD observations. There is no persistent aggregate grant.

## Reproduction

Use two build jobs, offline dependencies and only disposable loopback services as in the [previous plan](sfs-1254-incremental.md). Keep the original-key RustFS 1.1.0 endpoint and second local S3 service isolated. No destination credentials are given to the worker.

```sh
cargo test -p studiofs --test tier_live -- --ignored tier_pages_churn --nocapture --test-threads=1
cargo test -p studiofs-meta --features redis --lib -- tier::
cargo test -p studiofs-meta --features redis --lib -- startup_catch_up_drain pg_foreign_event_page_rejects_a_pruned_replay_gap pending_replay_lock_blocks_local_mutation_before_commit
```

Under target/churn035 the original graph walk failed on the first peer group (red.log). Two incoming keys then starved the original provider cursor at 34 instead of 64 (starve-red.log). The cache retained its first orphan page (retire-red.log). Settlement read back 78 cached samples instead of carrying the first scan's 75 hits (carry-red.log). Two base publications for one inode in one batch incorrectly projected both payloads (tail-red.log). The final fold keeps the last image. Local bridge tests also cover uncommitted pages, missing versions, overflow and eviction.

## Measured envelope

The final churn fixture (target/churnfinal035/live.log, 40.81 seconds) started at cut 43 on each controller. An independent sampler (cuts.log, backend, volume, version, checkpoint, prune floor) observed PostgreSQL at 51/51/50, 66/66/65 and 81/80/79 and Valkey at 48/48/47, 65/65/64 and 81/81/80. Thus the old cursor was genuinely below the prune floor between page advances. The worker reached cut 86 with the original cursor. No changes to checkpoint, time or retention policy.

A peer interleaved groups of 14, 14 and 12 new files with graph discovery and another two then one with provider pages. Payloads were untagged STANDARD, 64 KiB deterministic sources encoded to 449 bytes each. These exercise baseline untagged publication through current clients. No historical client binary ran. The first 36 unique keys included one shared reference. The original 36 plus 40 arrivals contributed 34,124 hot bytes. A further 1,347 bytes were reserved without remote credit. The fixture checked the original cursor reached 64 after spending two of its second 32 probes on incoming keys.

After the first qualified selection the fixture elected a different client and raised the test target to 84 keys to isolate one settlement. The old owner was rejected. Both successors observed the actual transition and settled at cut 90 with 35,022 hot and 449 remote bytes across 79 keys, matching independent PUT lengths. There were 75 cache hits, one freshly inspected outstanding key and three previously reserved arrivals. The two clients used different local metadata files in one test directory and could reuse the same disposable observation file after close. This is lease takeover and reopen evidence, not process-kill or cross-host cache sharing evidence.

The fixture establishes progress under bounded interleaved publications. A race within one page's exact authority check, a missing replay interval, too many changes between advances, a conflicting graph or unsupported mutation can still require rebuilding. A separate coordinator without local observations also pays for initial HEAD probes. Large workloads still need throughput measurement, especially with many settled receipts and under continuous writes faster than the page budget. Ordinary IO, heat and backup integration are outside this change. No physical capacity, million-key provider throughput or mounted activation claim.

## Final checks

Fifty distinct focused tests passed. In target/churn035, tail-green.log covers five metadata unit tests including 32,768 simulated identities and reopening three retirement pages. gate.log records formatting, cargo check and all-target Clippy with warnings denied. In target/churnfinal035, replay.log covers twelve startup/replay tests, layout.log covers six layout and twelve policy checks, unit.log covers seven worker tests, and live.log covers one two-controller workload. The ignored PostgreSQL replay-gap test from replay.log was run separately with its empty-window counterpart from that same test executable against the disposable controller (target/churnctrl035/gap.log, two passed). The five live regression controls in target/churnctrl035/controls.log passed in 149.97 seconds. Each live project retained IDs, unchanged lifecycle/versioning XML hashes and cleanup logs. No services were left running for these projects.
