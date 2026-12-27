# Optional tier policy on the existing metadata stream

## Purpose and context

Provide a metadata-only policy port to select a manual tier and reject stale changes on both shared controllers. ADR 0023 governs behavior. No object operations or automatic decisions belong here. The redb serving view in crates/studiofs-meta/src/redb_engine owns local creation. PgMetaEngine runs shared publication and replay for both controllers.

## Progress

- [x] 2026-12-27 UTC. Traced creation, existing SetXattr events, publication, replay, serving checkpoints and administrative export.
- [x] Prove local inheritance, policy isolation, stale fences and checkpoint import.
- [x] Fence publication in PostgreSQL and Valkey and run shared cases.
- [x] Inspect diff and run focused lint and regression controls.
- [ ] Independent review of the local commit.

## Surprises & Discoveries

Baseline checkpoint and event codecs preserve opaque xattr values. Older clients can mutate ordinary user xattrs, so control records must stay outside the mounted namespace.

## Decision Log

2026-12-27. Reuse baseline opaque rows and the ordered head as an optimistic fence. A head comparison rejects even unrelated concurrent writes, safely requiring a fresh read. Avoid modifying strict schemas and the checksum-pinned Redis library.

## Plan of Work

Add a typed optional tier policy port in crates/studiofs-meta/src/tier.rs and a redb implementation using one transaction for inheritance. Publish explicit changes against the observed head through pg_engine/shared_adapter.rs and redis_engine/publish.rs. Use the existing replay and dump formats. A fencing token identifies the latest coordination claim and provides no automatic worker.

## Concrete Steps

Run `cargo test -p studiofs-meta --features redis --test tier_policy` from the workspace. Start two disposable loopback controllers and run only named live tests. Keep build jobs at three. Review each failure before proceeding.

## Validation and Acceptance

Observe failure before implementation. Require stable inherited selection after rename, explicit selection protection, stale mutation rejection, compatible portable bytes and convergence across peers after reopen.

## Idempotence and Recovery

Use fresh temporary databases and unique volumes per test. Re-read after conflicts or uncertain acknowledgments. Remove only this run's containers after recording results.

## Interfaces and Dependencies

MetaEngineCore exposes an optional TierPolicyStore. Existing redb, postcard, tokio-postgres and Redis transport suffice.

## Artifacts and Notes

Retain local test logs under target/tier. Do not log connection settings.

## Outcomes & Retrospective

The initial development build used inode zero. [SFS-1250](../sfs-1250-linux-tier-gate.md) supersedes that address because it collided with the quota index on replay. The optional port uses opaque, versioned records at the last counter in reserved shared namespace zero. The key suffix is the target inode number, with zero for the volume. Ordinary files retain their full xattr namespace. Policy compares the exact dentry, local sequence, volume identity, observed head, revisions and generation. Local sampling briefly serializes with redb writes and performs no network I/O. Creation reads the parent and checks for retired inode numbers in the same transaction. Unlink leaves inert control records. The normal allocator uses fresh IDs. Explicit reuse by a new writer replaces a retired assignment. There is no historical record compactor here.

PostgreSQL checks the previously committed head inside the event transaction. Valkey uses an EVAL wrapper around the frozen v1 validation and commit functions, retaining duplicate handling and the existing durable publication path. Explicit operations require permission for that command. Claims return their own random token and revision. These are optimistic checks, without an election or lease. A new claim or mapping replacement fences prior work. A valid sample is never authorization to move objects.

The reverse portable restore first failed the PostgreSQL positive epoch constraint. Redis synthesizes epoch zero for the unactivated format 7 baseline. Only the exported copy with exactly the baseline requirements and write requirement is normalized to its initial epoch. Live state, changed requirements and activated epochs stay intact.

Local red tests exposed one reserved-row leak, one draft fence failure and one stale selection on explicit inode reuse. The shared test initially failed twice for the missing port. Both backends also reproduced premature child assignment, raw shared redb port exposure and premature visibility of a settled local epoch. A peer with no local lifecycle row needs the matching published base. Tests now cover both views.

On isolated PostgreSQL 18.7 and Valkey 9.2.1, run `cargo test -p studiofs-meta --features redis --test tier_policy_live -- --ignored --test-threads=1` with dedicated loopback STUDIOFS_TEST_PG_DSN and STUDIOFS_TEST_REDIS_URL. Six local cases and both shared directions passed. The shared cases exercise the administrative export and restore ports with target rebinding. They do not invoke CLI binaries or prove event pruning under load. File epochs use synthetic empty files.

A separate earlier check used a temporary writer linked to studiofs-meta at v0.2.8 (b4e2327c12dae232e92c3f31b35f7f37701fe451). Its ordinary xattr write, rename, directory creation and flush passed in both shared cases. This was a source-level integration check before the final fence refinements. Inspected SetXattr and checkpoint handling at v0.2.5, v0.2.7, v0.2.8, v0.3.0 and v0.3.4. No mounted or published-client qualification here. Official 0.3.0 and 0.3.4 remain final gates.

No tag adapter, recursive walker, automatic quota, placement, recall or residency accounting. Further work needs controller review and approval. Observed hot bytes remain unknown.

Final controls passed with three build jobs. Ran `cargo fmt -p studiofs-meta --check`, `cargo check -p studiofs-meta` with both `--no-default-features` and `--features redis`, `cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings` and `git diff --cached --check`. The following command passed 20 tests.

```sh
cargo test -p studiofs-meta --features redis --lib -- portable_protocol_only_normalizes redb_engine::tests::test_xattr redb_engine::tests::test_local_xattr redb_engine::tests::test_remove_base_xattr baseline_fixtures::baseline_serving_checkpoint snapshot::tests::serving_checkpoint redis_engine::replay::tests::head_state_missing_policy
```
