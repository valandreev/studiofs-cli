# Read-only BYOS attachments and mixed-client safety

Proposed for [SFS-1178](https://linear.app/valandreev/issue/SFS-1178), 0.3.6.
**Activation blocked on both backends.** This is a design and test contract.
[ADR 0018](0018-version-identities-and-capability-model.md) and the
[client support window](../persisted-format-compatibility.md#scope-and-binding-decisions)
apply throughout attach, use, detach and remount.

## Why the gate is closed

A disconnected 0.3.0 or 0.3.5 writer with an empty slot sees identical local
state whether another peer just attached there or did nothing.
[`mkdir`](../../crates/studiofs-vfs/src/vfs/namespace_ops.rs) calls
`create_dir_with_ino` locally after access and classification checks. It can
report success in both cases. No new server rule can make that old syscall
fail. A visible stub is unsafe and a parent ACL change denies unrelated writes.
Even if protection is evaluated only at **shared publication**, two gaps remain.

* PostgreSQL [version bump](../../crates/studiofs-meta/src/pg_engine/sql.rs)
  checks format, write requirement and epoch. A transaction guard could decode
  ordinary events and check a protected namespace index under the same row
  lock. Aborting a mixed batch also rejects unrelated work. The existing
  [journal](../../crates/studiofs-meta/src/shared_metadata/replication/journal.rs)
  has no BYOS conflict disposition. Never acknowledge discarded work or leave
  a permanently failing prefix ahead of ordinary writes.
* Valkey [`publish_validate`](../../crates/studiofs-meta/src/redis_engine/lua/studiofs_meta_v1.lua)
  takes opaque event payloads and has no binding lookup. The library blob is
  identical at v0.3.0, v0.3.5 and base 519839a5. Replacing it as suggested in
  SFS-1180 breaks [layout checksum validation](../../crates/studiofs-meta/src/redis_engine/keyspace.rs).
  A separate script can guard its own callers only. Legacy FCALL bypasses it.

Therefore refuse connect with a typed feature-unavailable result **before
persisting anything**. Keep ordinary service unchanged. Neither a session
census, version string, raised volume write floor, post-commit repair nor an
opt-in like tag 23 satisfies this contract. Reopen only with evidence that
every supported writer can isolate the conflicting operation, preserve local
work and continue unrelated publication. Changing what an old client may
claim locally or which writers are supported requires a separate owner decision.
The interfaces below are necessary conditions, not a working legacy fence.

## Binding and authority

SFS-1179 owns one shared_metadata state machine and contract suite. SFS-1180
implements the same port. A volume maps canonical `(parent_ino, name)` to
one active descriptor with fresh attachment UUID, dedicated root UUID,
monotonically allocated volume generation, S3 configuration reference (bucket
or bounded prefix) and opaque credential reference. Never reuse identities or
wrap counters. Detach compares the exact identity, retires it permanently and
releases the slot. Reconnect at that path is a new attach. An ordinary tracked
ancestor rename carries the binding by inode and changes inherited access.

Require a writable live mount, current mutation authority and effective
[`ReadWrite`](../../crates/studiofs-vfs/src/vfs/acl.rs) on the parent for
both operations. Use the existing principal and inheritance rules. No admin
role. Serialize local namespace changes during validation, require a published
parent and resolve aliases against the committed view. Reject pending conflicting
local edits. Reject volume root, invalid names, occupied or equivalent names,
Trash, Scratch, discard, virtual parents and nesting at any depth. Check both
local classification and shared ancestry. Never replace a file or directory.

## Online commit and conflict contract

Submit `Apply(request_id, expected_head, expected_revision, operation)` only
online. Never enqueue an offline journal intent. Resolve ambiguous replies by
request ID and identical operation digest before testing preconditions again.
Return the original outcome on duplicate, reject ID reuse with different input.
Do not install a speculative local binding.

1. Read a consistent published namespace and ACL cut from checkpoint plus
   replay through head H, with attachment revision R. Check the parent, slot,
   principal and identity there. Revalidate live write authority and the
   publication fence at commit. Compare H and R atomically, including any
   independent ACL/authority epochs used by the implementation. On change,
   reread and reauthorize. Never retry detach against a replacement identity.
2. PostgreSQL uses additive volume-keyed tables under the migration lock,
   then one transaction locking metadata_state and the attachment revision
   in publication order. Valkey uses same-volume hash-slot keys and a separate
   validated EVAL, following [`publish_tier_cmd`](../../crates/studiofs-meta/src/redis_engine/lua_library.rs).
   Validate types, bounds and predicates before mutation. Require a single
   indivisible state change including binding/tombstone, generation, ordered
   record (H, R+1), retry receipt and sealed credential install/removal.
   Script isolation alone cannot roll back a partial write. Prove failure
   atomicity before enabling either adapter.
3. Every ordinary publisher must serialize against that same state. Evaluate
   the complete namespace effect including aliases, replacement, links,
   recursive removal, directory merges and moves into excluded trees. If
   create wins, attach fails occupied. If attach wins, reject the conflicting
   claim or destructive ancestor operation without losing dependent edits,
   blocking independent writes or exposing a second owner. Preserve a valid
   tracked ancestor move. A new-client head comparison like the
   [tier check](../../crates/studiofs-meta/src/pg_engine/shared_adapter.rs)
   solves only the attach side of this race.

## Encoding, replay and recovery

* Keep format 7, policy, wire-1 tags, checkpoint 4 and Valkey registry/library
  unchanged. [Unknown event tags fail decode](../../crates/studiofs-meta/src/events.rs).
  Use a separate volume-scoped v1 stream of length-delimited attach and
  retire records with explicit kind, H, R and descriptor or retired identity.
  Reuse the event codec machinery behind a separate decoder. Never emit
  these tags, a dentry or a synthetic inode into baseline replay. Negotiate
  v1 by probing the extension header (volume UUID, schema, revision, floor)
  during existing background sync. Absent on an unexpanded volume means
  disabled. Unknown, missing previously observed state, gaps or mismatched
  cuts suspend projection and control operations pending verified resync.
* Sample both heads consistently on catch-up, including when H is unchanged.
  Apply records at H in revision order before ordinary H+1. On reconnect
  recheck authority and catch up before serving cached external data. Use
  existing replay wakeups and periodic reconciliation. No foreground remote
  dependency for ordinary IO. Preserve newer local edits on collision.
* Pair the unchanged [serving checkpoint](../../crates/studiofs-meta/src/snapshot.rs)
  with a separately versioned extension image at the same volume and cut
  (H,R), containing active descriptors, retired identities and generation
  high-water mark. Retain a reconstructible image and ordered tail across
  pruning. A legacy checkpoint cannot erase the extension. For an unpaired
  bootstrap require a consistent current full extension image and ordinary
  replay to its H before projection. Never infer detach from absence.
* Optional redb tables `byos_v1_roots` (slot to identity), `byos_v1_records`
  (identity to descriptor or tombstone) and `byos_v1_state` (volume, cut,
  generation floor) update together with replay progress. Rebuild from a
  verified cut on mismatch. No layout bump or table creation on ordinary
  volumes. Preserve existing local rollback there. Disable new connects
  first, retain disconnect and protection until all roots retire, preserve
  receipts and retirement history through recovery. Never strip active state.
* Portable dump/load must pair the same cut across backends and require a
  BYOS-aware importer for extension-bearing dumps. Refuse lossy export,
  unsupported target or overwrite. Restore protected roots without credentials.
  Backup captures descriptors and retirement state only for this feature.
  Never import object inventory. Keep even sealed secrets out of replication,
  redb, checkpoints, dumps and diagnostics. SFS-1182 owns the separate bound
  credential store and on-demand access. Missing credentials give a typed
  error and still permit disconnect without provider access.

## Projection and isolation

SFS-1181–1183 expose completed S3 objects through scoped listing, stat and
conditioned range reads only. Inherit parent ACL on every access including
cache hits. NoAccess hides, ReadOnly and ReadWrite permit reads. Use virtual
inodes disjoint from tracked, scratch and ignored ranges. Ignore rules cannot
reclassify roots. Reject all content, attribute and namespace mutations,
including cross-boundary moves, with EROFS or STATUS_MEDIA_WRITE_PROTECTED.
Read-only flush and fsync are harmless. Keep provider calls outside locks and
mount startup.

SFS-1188 keys handles, caches and in-flight results by attachment ID and
generation. Serialize final delivery with detach apply, invalidate parent and
entry caches, bypass native file-data caching, drop credentials and deny new
opens and stale reads including warm hits. Reclaim inaccessible chunks
asynchronously. Reattach never redirects handles. Partitioned peers cannot
observe retirement until replay. Returned bytes and provider keys are outside
detach's control.

Capture only root placeholders at the snapshot cut. On aware `smount` they
remain unavailable even after detach or reattach. Legacy views omit them.
No live provider lookup or bytes. Exclude external content from logical and
hot quota, tiering, backup, snapshot creation/cleanup, fsck, Janitor, GC and
destroy. No source copy, write or delete, including during disconnect.

## Evidence required before activation

Start each change with a failing focused test, then rerun it and regression
controls. These are future gates. No runtime behavior is claimed here.

1. Run published 0.3.0 and 0.3.5 peers on PostgreSQL and Valkey before,
   during and after attach, including remount, stale offline create, rename
   over target, ancestor deletion and mixed pending batches. Prove invisibility,
   protected ownership and continued unrelated read/write/delete and replay.
2. Share backend tests for both race orders, ACL revocation, authority loss,
   reserved paths, duplicate/lost replies, interrupted commits, unchanged H,
   checkpoint pruning, old checkpoint writers, redb reopen, non-BYOS rollback,
   bidirectional portable restore, missing credentials and stale generations.
3. Use the registered backend-matrix scenario with bounded state barriers for
   warm and in-flight detach, reconnect and native invalidation. Assert zero
   external maintenance calls, placeholder-only snapshots, quota exclusion
   and secret-free artifacts with controlled fixtures.
