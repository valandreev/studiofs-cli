# SFS-1250 Linux manual tier qualification

This is the earlier manual qualification record. See the [later mounted worker checks](exec-plans/sfs-1255-mounted.md) for scoped Linux activation and eventual hot recovery.

**STOP for movement and automatic placement.** A published generation can
still validate after a new snapshot protects its object. The safe subset
is [mounted policy and bounded observation](manual-tier.md). The [Stage A
contract](adr/0023-manual-tier-policy.md) remains open.

## What the two clients proved

Tested code `38b3b3232170c5cb0c2388da1cd4c4cb867b37a5`, tree
`4624405c70722d51fc2045323600da84582536da`, based on
`2eced71fa1a27cdd1acf73a0dc50f8c6ef3b148b`. The
[fixture](../crates/studiofs/tests/tier_live.rs) uses separate local metadata,
cache and VFS instances on one disposable volume per controller. A populated
checkpoint must go through restore. Fresh-volume initialization of a nonempty
checkpoint on Valkey produced no pin for the seeded object. The
[restore path](../crates/studiofs-meta/src/redis_engine/metadata_admin.rs)
explicitly rebuilds reachability. Never interpret an empty result from an
unverified bootstrap as evidence of no references.

1. Two 65,536-byte files reference the same immutable compressed fragment
   (object 1099511627787, namespace 2 counter 11). Each client starts with
   an empty cache for the object, checks an
   offset read, full content and the range again, then confirms a cache entry.
2. One client sets hot on `a`, then cold recursively on the root. The other
   sees the protected explicit choice and `b` inherited cold. The root counts
   one object and one protective reference to it. The view of `b` alone
   counts one object and zero visible protections. Both refuse movement.
3. A new volume claim validates for `b`. The peer changes `a` to cold.
   The old sample fails remote head validation. After sync, the live view
   contains no protective policy for that object. A new sample validates.
4. Register a real manual Snapshot v2 cut, without publishing another inode
   generation. Both controllers reported cut 6, both clients saw the pin,
   and the same sample and claim still validated. The scoped report continued
   to refuse movement. The fixture uses whole-volume queries only as an
   independent check on three synthetic files.
5. A newly created peer file inherits cold. Before starting its uploader,
   a local write and fsync leave the observation pending with unknown bytes.
   After publication the other client verifies a nonzero offset and the entire
   32,128-byte payload. No tier request is sent by the write path.
6. After publication the two VFS unlinks reduce logical usage from 163,200
   to 97,664 and then 32,128 bytes. Both names disappear. The snapshot pin
   remains and the original encoded length and SHA-256 still match. Both
   local and combined reference queries still include the object. This does
   not isolate the snapshot as the sole remaining protection. A same-size
   local overlay on the remaining file makes its observation pending again.

## Why no safe dispatch follows

The [publication check](../crates/studiofs-meta/src/pg_engine/tier_policy.rs)
compares the remote metadata head, local sample and token. The
[PostgreSQL snapshot transaction](../crates/studiofs-meta/src/pg_engine/snapshot_control.rs)
reads the head under a shared lock. Valkey's
[cut registration](../crates/studiofs-meta/src/redis_engine/lua/studiofs_meta_v1.lua)
also records the current head. Neither operation requires an inode event that
would invalidate the token.

[PostgreSQL](../crates/studiofs-meta/src/pg_engine/snapshot_reachability.rs)
has current inode/object edges and intervals. Valkey has forward inode
membership, aggregate reference counts and intervals. The shared
[Janitor protection result](../crates/studiofs-meta/src/shared_metadata/lifecycle/janitor_policy.rs)
answers whether references or pins exist. It cannot distinguish the requested
reference from another owner's hot, hidden, uploaded or retained reference.
Even an exact count at one instant cannot exclude a later pin or policy change.
The deletion claim requires an unreferenced object and changes GC state. Never
take it for a live tier candidate or hold a Janitor lock over provider I/O.

**Smallest next design question.** Can both backends issue a bounded eligibility
proof for a single candidate with one verified live owner, rejecting every
additional reference, pin, unsettled upload and incomplete ledger? Require an
atomic invalidation or reservation shared with publication, protective policy
changes, snapshot and retained-reference admission. Define how to prevent or
handle a conflicting change after tag acceptance while an asynchronous
transition remains possible. A second HEAD or rereading the publication token
cannot close that interval. Require independent tag authority as well. Keep
shared objects blocked until all owners can be checked. No new reservation,
GC authority or provider mutation is implemented here.

## Compatibility finding

The first unlink after tier replay failed with an inconsistent logical usage
index. The two live files measured 131,072 logical bytes before the policy
events and zero afterwards. A tier record used `SetXattr` on inode zero.
[Foreign replay](../crates/studiofs-meta/src/redb_engine/replication.rs)
invalidates that inode. The [quota index](../crates/studiofs-meta/src/redb_engine/logical_usage.rs)
stores its total at key zero, so treating that key as an absent file subtracted
the total. A reader-only fix would leave released writers exposed.

The unreleased tier event now addresses counter `(1 << 39) - 1` in allocator
namespace zero. [Shared allocators](../crates/studiofs-meta/src/allocator_state.rs)
reject namespace zero. The key suffix for volume policy remains zero. A local
or imported real inode at the control address blocks tier operations.
No quota, replay, snapshot, deletion, lease or ordinary event format changed.
The superseded development encoding was confined to disposable fixtures.
Do not mix the earlier development commits with this encoding or reuse their
test volumes. No migration from unreleased fixture data is provided.

Source checks on official tags 0.3.0 (`8e3519ba37f77c5f1f14ded9413e674c16f75e3a`)
and 0.3.4 (`21a7904230a05c0b4d71b76ed2b417e5f5aa3b55`) confirmed the
zero-key hazard and reserved allocator namespace. Published-client runs remain
a native gate.

## Provider evidence and limits

Linux fixtures used PostgreSQL 18.7, Valkey 9.2.1 and two RustFS 1.1.0
servers pinned to the [qualification digest and source](sfs-1242-provider-qualification.md).
Only the source endpoint was used by StudioFS. A separate
[adapter control](../crates/studiofs-data/tests/tier_provider.rs) used
`vol/objects/f24f/80b7d3c1b844f24f/0` and repeated the check with
`vol/objects/edcf/b000dae7ca26edcf/0`, outside both VFS volumes. The rule
was preinstalled on its disposable prefix. Source lifecycle and versioning
XML compared byte-for-byte equal after the run. No tagged dispatch was made
on the VFS volumes.

| Capability | Linux evidence | Boundary |
| --- | --- | --- |
| Manual policy | Two VFS clients, recursive protection, inherited new child, pending writes, shared bytes, peer readback | Native FUSE, Windows, macOS and mixed released binaries remain open |
| Immediate classes and tags | STANDARD and REDUCED_REDUNDANCY controls, unrelated tag preserved, invalid identity refused | No generic existing-key replacement or arbitrary archive class |
| Named transition | 262,144 bytes of content encoded to 728 bytes, observed ARCH1242, authenticated full and range reads before and after, temporary restore and extension | Dedicated provider control only. No mounted movement or automated recall |
| Restored state | At 23:50:53 UTC on 2026-12-27 both keys’ HEAD responses reported completed restore until 00:00 UTC on December 31. LIST with RestoreStatus omitted it. Original-key HTTP 206 bytes 33–201 matched the full encoded body | No proof of eviction, physical space or a complete per-volume hot total |

RustFS release source `6fcef9a75995e4e97ac5c65b07c06ab853b0b8af`
[requires positive restore days](https://github.com/rustfs/rustfs/blob/1.1.0/crates/ecstore/src/bucket/lifecycle/bucket_lifecycle_ops.rs#L5789-L5791),
[rounds the deadline](https://github.com/rustfs/rustfs/blob/1.1.0/crates/lifecycle/src/core.rs#L1186-L1224)
and [evaluates removal later](https://github.com/rustfs/rustfs/blob/1.1.0/crates/lifecycle/src/core.rs#L1352-L1372).
No debug acceleration, wall-clock manipulation or artificial expiry was used.
A real expiry run must distinguish service routing, local copy removal and
continued original-key integrity. A bounded, time-stamped logical estimate
would still need complete unique-key coverage, concurrent-change detection,
and explicit handling of absent or stale evidence. Cluster totals omit
restored increments and attribution. Hot bytes remain null and automatic
placement stays disabled.
