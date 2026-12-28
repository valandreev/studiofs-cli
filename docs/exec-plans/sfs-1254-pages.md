# Paged automatic inventory and parked protection

## Purpose

Replace the single-response inventory and inline receipt ceiling in [feedback](sfs-1254-loop.md). Keep a single active mutation and allow ambiguous withdrawals to coexist with unrelated eligible selections. Never assume provider cancellation. Preserve all payload, snapshot and GC contracts.

## Plan and progress

- [x] Reproduce oversize refusal and ambiguous selection blocking the worker.
- [x] Page authoritative references into a private disk index. Validate the cut, lease and binding before spending any evidence.
- [x] Journal per-key recovery information before retiring the volume slot. Hold parked bytes until fresh observation.
- [x] Check a nested disposable volume on both controllers with the original RustFS endpoint. Include turnover, shared owners, namespace invalidation and recovery.

## Evidence and decisions

Retain focused logs under target/page035. Two build jobs. The worker must abandon partial observations on failure and rebuild for a changed claim. Only server-side transitions and RestoreObject are permitted.

## Design

Use the original operator qualification and trusted, complete controller bootstrap. [PostgreSQL](../../crates/studiofs-meta/src/pg_engine/tier_inventory.sql) keysets follow (ino, object_id) and (object_id, start_version) within a volume, 32 rows at a time. [Valkey](../../crates/studiofs-meta/src/redis_engine/lua/tier_inventory.lua) scans edges, open keys and history using string cursors. COUNT is a hint. Compact hashes can return more than 32 fields. Refuse replies over 512 matches. Count distinct open and history keys against HLEN and validate refcounts. Shared owners and any historical interval prohibit selection. Missing live/open parity, trash authority, changed volume, unqualified ownership or an incomplete walk fails closed. Snapshot changes can preserve the metadata cut, so final per-object qualification still checks current pins.

The [disk index](../../crates/studiofs-meta/src/tier/index.rs) uses a separate anonymous local file and a four-MiB redb cache. It stores one row per object and a disk ordering by published modification time and immutable ID. Duplicate cursor entries merge idempotently, including nonadjacent owner edges and historical rows. No foreground callback accesses this index. Only an active background owner may use the [sweep](../../crates/studiofs-vfs/src/vfs/tier/cycle.rs). Advance by one controller page or 32 object observations at a time. Earlier yields expose progress only. Partial scan state is disposable. A lost claim or process starts a fresh walk. No volatile cursor or pre-crash savings claim is trusted after takeover.

The full provider observation window is still limited to 15 seconds from the first HEAD and can be shortened by a restore deadline. The controller walk precedes that window. There are two canonical-layout HEADs per ID. A stale window or busy cut may prevent convergence. The disk test establishes metadata cardinality, not provider throughput. Before multi-TB activation, sustained operation needs validated incremental observation reuse or an independently qualified uncertainty bound. This checkpoint makes no physical capacity or mounted performance claim.

A withdrawn selection without definitive completion stays pending in the per-object journal. A transition observed without recall capacity can also park. The worker writes a reserved keyed xattr with the expected head, reads back the exact intent, and conditionally retires the volume slot. The live slot wins across the two publications. Existing bounded inline receipts remain readable. Further settlements use the journal when the inline envelope is full or the object already has journal history. The admission gate refuses duplicate selection. A parked key does not consume the serial mutation slot, but its entire encoded length remains reserved. Over-tolerance uncertainty intentionally stops additional drains. No elapsed time or removed tag can establish cancellation.

Reconciliation inspects parked keys once per sweep. A quiet batch returns instead of polling an unchanged parked key. Active work has at most twelve paced passes per batch. A late transitioned key with sufficient reserved recall capacity reenters Protect and follows the existing one-day native restore path. No new provider adapter, lifecycle, payload upload or deletion behavior.

## Reproduction

Use unique loopback controllers and the isolated RustFS pair from the [dispatch fixture](sfs-1253-dispatch.md). No production environment is needed.

```sh
cargo test -p studiofs --test tier_live -- --ignored tier_pages --nocapture --test-threads=1
cargo test -p studiofs-meta --features redis --lib -- tier::
```

The baseline reproduced two failures in red.log. The larger graph was unsupported, and the smaller graph monopolized the outstanding slot. The first implementation freed the slot. Its ten-key control correctly paused because one 449-byte reservation exceeded 10% of a seven-key target. The test now asserts Refresh there. The larger test requires unrelated dispatch. An additional admission test failed before the duplicate-journal guard and passed afterward (duplicate-red.log and duplicate-green.log). Three metadata unit tests passed, including 32,768 unique IDs with nonadjacent duplicates, history, a missing-count rejection and 96 journal entries. See index.log.

Both final paged cases passed on PostgreSQL and Valkey with two local RustFS 1.1.0 containers (sweep-live.log, 89.44 seconds). A nested fixture mapped 37 published inode edges to 36 unique 449-byte keys. PostgreSQL took five controller pages, Valkey four including the final journal check. A duplicate crossed the PostgreSQL owner-page boundary. The compact Valkey hash was small enough to return its fields together. Both used a second provider observation page. Inserting a directory, renaming it and adding a hardlink invalidated both a partial controller scan and a sweep paused after 32 keys. A snapshot created between pages prevented a further drain.

The fixture simulates interruption by stopping after the journal write with the original slot still outstanding. It exercises replay and coordinator takeover without killing a process. The worker parks the uncertain original key and selects a different eligible owner. To exercise a late completion deterministically, the fixture separately reapplies the qualified selection tag to the still-default original owner after checking its current qualification. This is a simulated late request, not evidence about internal RustFS queue ordering. The fixture waits for actual provider transitions on both keys and hands off the lease with room set to 35 keys. Both controllers reserved 898 bytes with zero remote credit at takeover. After the worker's native temporary return, checks of every provider key and the independent PUT lengths matched 15,715 logical hot bytes and 449 remote bytes, with no pending or unknown bytes. This is a capacity-adjusted recovery check, not fixed-target convergence at production scale.

Formatting, cargo check and all-target Clippy with warnings denied passed (gate.log). Six PostgreSQL layout and twelve policy tests passed (layout.log). The existing automatic and shared-reference controls use controls.log. Only the isolated projects tierpage035-400b37d and sfspage035-400b37d are used. No destination credentials enter the worker.
