# SFS-1212 Reduce foreground settings and directory reads

## Purpose / Big Picture

Extending files should reuse the mounted volume policy, including an unlimited quota. Listing a directory should resolve child permissions from a single local snapshot and preserve cached attributes outside the configured fetch window.

## Progress

- [x] (2026-12-13) Trace retained_store, local settings CAS and replay, ACL precedence, and directory cache admission. Inspect PR #1175 at 80bcb931 read-only.
- [x] (2026-12-13) Reproduced 64 settings reads, 20,000 scalar ACL transactions, and eviction of the second cached file with a one-inode cap.
- [x] (2026-12-13) Implement commit-aware settings caching, runtime forwarding, one-snapshot ACL resolution and observed cache admission.
- [x] (2026-12-13) Completed focused tests, check, Clippy, formatting and whitespace validation.
- [x] (2026-12-13) Integrated SFS-1200 at 695b6210, verified base-only replay and exercised a two-child listing across a rule change.
- [x] (2026-12-13) Preserve crossed read errors and let quota readers bypass the cache during settings commits.

## Surprises & Discoveries

PgMetaEngine and the read-only wrapper delegate to local redb. Reset is currently emitted only on quota enablement, so it cannot be the only signal for invalidating settings.

The two review regressions failed before the fix. A repaired record hid a serialization error, and try_lock failed at the commit boundary.

## Decision Log

Invalidate and advance the generation before redb commit under the single-writer guard. Reads that see a commit in progress return a direct local snapshot without filling the cache. A drop guard restores caching on every exit. Only successful reads retry across invalidation.

Keep cache lifetime per RedbMetaEngine. Mark changed settings on the write transaction independently of replication notifications. Resolve exact then wildcard in the same snapshot, checking overlay tombstones before base rules. Preserve local dirty and scratch data. Capture ACL epochs before computing parent permissions.

## Context and Orientation

In crates/studiofs-meta/src, redb_engine.rs owns transaction commit and redb_engine/volume_settings.rs handles CAS and replay. The MetaAcl port in engine.rs reaches redb_engine/acl.rs through pg_engine/local_traits.rs and read_only.rs. In crates/studiofs-vfs/src/vfs, statfs.rs reads the policy and namespace_ops.rs joins directory sources and populates caches through acl.rs.

## Plan of Work

Count begin_read_txn calls on the test thread. Exercise 64 consecutive policy reads and a listing of 10,000 inode numbers. Add a capped directory cache regression. Cache only successfully decoded settings and serialize invalidation with commit. Batch child rules, validate epochs, and restrict attribute admission to observed children.

## Concrete Steps

From the checkout set $env:CARGO_TARGET_DIR = Join-Path $PWD 'target/sfs1212'. Run cargo test -j 3 -p studiofs-meta -p studiofs-vfs --lib -- redb_engine::volume_settings::tests:: redb_engine::acl::tests:: vfs::namespace::tests::readdir vfs::acl::tests::readdir vfs::acl::tests::effective_acl_cache_ vfs::tests::logical_quota_ coherence_degradation_retires_os_cache_generation. Check both packages with cargo check -j 3 and cargo clippy -j 3 --all-targets -- -D warnings using -p studiofs-meta -p studiofs-vfs. Run cargo fmt --all -- --check and git diff --check.

## Validation and Acceptance

Expect one cold settings transaction per generation and one child ACL transaction with or without rules. Verify inherited visibility, exact overrides, wildcard fallback, stale observation rejection and unaffected cache entries.

## Idempotence and Recovery

Tests use disposable local databases. Repeat the focused commands after edits. No persisted schema changes or service setup are required.

## Artifacts and Notes

The merge retains one AclEpochs type and one cache_effective_access_levels insertion path for both individual lookups and listings. BEFORE_ACL_INSERT runs before locking. The namespace bump drops the guard before AFTER_ACL_NAMESPACE_BUMP can re-enter the cache. Coherence loss retires observations and evicts stale parents before advancing the ACL namespace epoch. Explicit Reset still invalidates settings.

## Interfaces and Dependencies

MetaAcl gains a batch method with a scalar fallback for other implementations. RuntimeMetaHandle, PgMetaEngine and ReadOnlyMetaEngine delegate the batch to local redb. MetaVolumeSettings exposes cache invalidation for synthesized reset intents.

## Outcomes & Retrospective

On Windows, 14 metadata and 17 VFS tests passed. The counters measured one cold transaction across 64 settings reads per generation and one ACL transaction across 10,000 inode IDs with and without rules. These are component counts, not the total cost of a directory listing or a quota-enabled write. The one-inode cap now preserves the unfetched attribute. A deterministic commit during a cold read forced a reload, and both ACL epoch changes rejected stale batches.

Both affected crates passed check and Clippy with all targets and warnings denied. Workspace formatting and git diff --check passed. No full suites, mounted tests or live services ran. ACL batch storage errors propagate to the caller to avoid treating unavailable rules as inherited grants.

Revision 2026-12-13. Recorded initial failures, runtime forwarding, observed results and the merge boundary with SFS-1200.

Revision 2026-12-13 after integration. On Windows the combined filters passed 15 metadata and 23 VFS tests. The exact stale-parent coherence-loss test passed again in 0.10 seconds under a 30-second process deadline. The base-only test warmed the default policy and replayed two limits without a local overlay. The second limit changed without quota enablement and required one fresh read. The listing test warmed the parent and verified that neither child was admitted across a rule change. Source inspection confirmed both ordinary listing APIs propagate batch errors before inheritance or ACL admission. No storage fault was injected. Both crates passed check and all-target Clippy with warnings denied. Formatting and whitespace checks passed.

Revision 2026-12-13 after PR #1187 review. Both failing cases passed after the fix, along with the unwind regression and existing crossed-fill test. The volume_settings and acl unit filters passed 18 tests on Windows. Two reads at the commit boundary opened two local snapshots, then two reads after rollback or success opened one. Rollback used a test error immediately before commit. No physical fsync failure was injected. cargo check and all-target Clippy with warnings denied passed for studiofs-meta with three jobs. Workspace formatting and git diff --check passed.
