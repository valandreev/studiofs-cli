# Protection and logical hot-byte evidence

This report records the original inactive-target checkpoint and its
limitations. The [current mounted workflow](manual-tier.md#enable-a-soft-logical-target)
uses explicit RustFS opt-in, bounded logical estimates and
[shared foreground evidence](sfs-1252-shared-demand.md). Exact physical
residency remains unknown. See [ADR 0023](adr/0023-manual-tier-policy.md).

## Optional control record

The [existing volume record](../crates/studiofs-meta/src/tier.rs) keeps its
revision, compare-and-set head and mapping. A configured target uses version
2 followed by eight little-endian bytes for a positive target, then the
unchanged v1 postcard body. Unset targets and inode records still emit v1.
The decoder rejects v2 for inodes, zero targets, malformed bodies and
trailing bytes. Configuration clears the claim. A new claim preserves
the target. Both controllers use the same conditional event path.
Ordinary clients carry opaque xattrs and need no new capability. A tier
reader that understands only v1 rejects the optional v2 volume operation.
There is no change to FormatInfo, ordinary events, logical quota, foreground
read/write callbacks or maintenance traffic.

## A publication token cannot fence retention

The [two-client VFS test](../crates/studiofs/tests/tier_live.rs) holds a
single policy sample and claim for a published object at cut 6. Two files
share that object. The peer's earlier policy change invalidated the preceding
sample. Neither controller changed the current publication token's validity
during the following independent snapshot operations.

| Operation on the disposable volume | PostgreSQL 18.7 pin | Valkey 9.2.1 pin | Token validates |
| --- | --- | --- | --- |
| Before registration | absent | absent | yes |
| Register first cut | present | present | yes |
| Request deletion, no mount or creation lease | absent | present | yes |
| Claim cleanup and finalize the unmaterialized cut | absent | absent | yes |
| Register different snapshot ID at the same cut | present | present | yes |
| Save one-byte planning target | present | present | no |

The test asserts both clients' views after registration, finalization and
replacement. It records the intermediate deleting state. No snapshot
artifacts had been produced. The cleanup claim was for that synthetic
snapshot only. The test takes no object deletion claim. It then publishes
32,128 bytes despite a one-byte planning target and verifies the other
client's range and full content. After unlinking both original names, the
pin and encoded object remain. Local protections also remain, so this cannot
establish a sole remaining owner.

[PostgreSQL](../crates/studiofs-meta/src/pg_engine/janitor.rs) pins a deleting
cut while a live mount lease exists. [Valkey](../crates/studiofs-meta/src/redis_engine/lua/studiofs_meta_v1.lua)
retains the cut until fenced cleanup finalization. The snapshot lifecycle
label alone cannot decide pin membership. Matching head, cut number and even
identical before/after protection flags can hide intervening changes.

The [publication test](../crates/studiofs-meta/src/pg_engine/tier_policy.rs)
uses the metadata head, local sample and token. PostgreSQL could query
current edges by object and reject a second owner plus any relevant interval,
upload or pin in one transaction. Valkey could check one expected inode's
forward edge, aggregate count and protection in one script. Both require
complete ledgers and independent alias and policy checks. Neither would
reserve future admission. The [Janitor result](../crates/studiofs-meta/src/shared_metadata/lifecycle/janitor_policy.rs)
only reports membership. A live candidate cannot take a deletion claim.
Trash, hidden aliases, local open handles and uncommitted peer changes
cannot be ruled out by a scoped walk or a remote count.

Source inspection of v0.3.0 and v0.3.4 found the same shared-lock
PostgreSQL cut read and the same Valkey library as this checkout
(Git blob `f9d84108d581d9a10c2de016e96ebdaf3d578ca0`). A new-client lock
or additional event from an updated client would miss old admissions.
No historical binaries were run. A lock held only to tag acceptance would
still leave the asynchronous lifecycle interval open. Tag withdrawal cannot
guarantee cancellation. No supported conditional operation ties provider
execution to controller state.

**Decision.** Keep manual policies and observations available. Block dispatch.
To proceed under the current safety contract, first define an enforceable
single-owner reservation respected by all admission paths, including older
clients, leases, publication, rename/link, retained trash and snapshot cuts.
Define behavior for conflicts until provider completion and after ambiguous
timeouts. If that needs a protocol change, scope it separately. A less
restrictive model that permits already accepted transitions despite later
protection requires a separate owner decision and still needs safe tag
ownership. Neither approach is implemented.

## RustFS original-key observations

A fresh isolated pair used the [qualified RustFS 1.1.0 digest](sfs-1242-provider-qualification.md).
Only the source endpoint served probes. Three provider controls used
deterministic bodies of 251, 502 and 753 bytes under `vol/objects/`. These
are raw S3 test bodies, separate from the StudioFS encoded adapter test.

1. Create keys ordered 0002 and 0003. Read one entry with ListObjectsV2
   `MaxKeys=1`, insert 0001, then resume via the returned continuation
   token. The completed pass saw 0002 and 0003 (1,255 bytes). An immediate
   fresh pass saw all three (1,506 bytes). Each pass was limited to eight
   pages. An exhausted cursor cannot certify complete coverage.
2. Select `vol/objects/0002/0000010000000002/0` under the isolated rule.
   HEAD changed from omitted class to ARCH1242, with unchanged length 502.
   At 08:03:08 UTC on 2026-12-28, HEAD reported a completed restore through
   December 30 00:00 UTC and then renewal through January 1 2027 00:00 UTC.
   LIST still returned ARCH1242 and omitted the requested RestoreStatus
   twice. Full and HTTP 206 bytes 33–201 matched the original fixture before
   transition, after transition, after restore and after renewal.
3. During the verified future deadline the 502 bytes are one temporary
   service observation. They cannot be added to a second 502-byte cold copy
   as distinct payload. Neither a pre-restore GET nor a missing header proves
   local service. No expiry was induced or observed.

The separate [adapter control](../crates/studiofs-data/tests/tier_provider.rs)
repeated transition, read-through, restore and renewal on the 728-byte
encoded key `vol/objects/dee9/b7b1e34d7636dee9/0`. The original source
lifecycle and versioning XML still matched byte for byte. The VFS volumes
used their own prefixes outside the rule.

In the [release routing code](https://github.com/rustfs/rustfs/blob/1.1.0/crates/ecstore/src/bucket/lifecycle/bucket_lifecycle_ops.rs#L5729-L5746),
an in-progress restore with internal copyback metadata can route locally.
A public pending header alone cannot resolve that branch. Completed service
depends on the [provider's expiry check](https://github.com/rustfs/rustfs/blob/1.1.0/crates/filemeta/src/fileinfo.rs#L1732-L1740).
A future bounded logical estimate would need a complete versioned inventory
of unique published and retained canonical keys, changes since each page,
and fresh un-ranged HEADs bound to identity, length and configuration.
Restart without a valid cursor baseline, conflicts, pending operations,
missing evidence and deadline crossings invalidate affected coverage.
An independent provider change can occur without a metadata event. Show
dated observations separately. Keep total occupancy unknown until expiry
and coverage semantics are proven. No inference from disk or cluster totals.

## Foreground demand at the original checkpoint

SFS-1252 requires explicit foreground origin at the successful caller boundary.
[Read windows](../crates/studiofs-vfs/src/vfs/io_ops.rs) can fetch more bytes
than returned. Retained restores reuse ordered reads. A download-budget
priority flag misses cache hits and cannot identify user demand. Count only
returned or accepted bytes tied to the actual generation, never speculative
windows, retries, scrubs, restore copies, snapshots or headless backup.
Unseen is unknown. A bounded, decaying peer summary needs duplicate and
restart handling, a clock-skew policy and a separate p95/p99 comparison
with collection off. That revision lacked a verified common origin contract
for those callers. No counters, queues, timers, atime updates or peer traffic
were added. No performance parity claim is made.
