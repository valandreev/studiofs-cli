# Shared inactive hot target and protection checks

## Purpose and context

Follow ADR 0023 and the Linux SFS-1250 gate. Reproduce changes to snapshot protection at a fixed metadata head. Keep provider mutation disabled. Allow only shared planning intent with explicit inactive readback and unknown occupancy.

## Progress

- [x] Check the existing control record, authority path and published-generation gate.
- [x] Test a snapshot pin cycle on both controllers and inspect provider service evidence.
- [x] Exercise opt-in target persistence, conflicts, authentication, old records and quota isolation.
- [x] Review demand origin and performance prerequisites, verify changes and remove fixtures.

## Plan of work and interfaces

Extend the disposable two-client test. Reuse the mounted tier request, volume CAS and opaque record for an inert positive byte target. Reject unsupported encodings. No baseline protocol, allocator, Janitor, foreground path, provider adapter or worker changes.

## Decision log

Keep explicit planning separate from activation. A target must never trigger movement or participate in write admission. Test the head fence rather than assuming a matching version proves reference coverage.

## Validation and acceptance

Use two build jobs and disposable loopback controllers only. Run focused red and green tests, format, check, lint and diff checks. Keep logs under target/stageb.

## Idempotence and recovery

Each live run has fresh volume IDs. Repeated equal CLI requests do not advance the revision. Re-read on ambiguity and clear intent explicitly. Remove only the dedicated Compose projects.

## Surprises and discoveries

A snapshot replacement under the same claim failed the first stale-token assertion. The second run found that Valkey retains a deleting pin until cleanup. The final fixture explicitly claims and finalizes only the new unmaterialized test snapshot. It asserts the same token remains valid through addition, removal and replacement, then goes stale on the shared target change. A paged RustFS listing missed a concurrent insertion behind its cursor.

Before implementation the new CLI case rejected the argument, the v2 reader returned Unsupported and the mounted query rejected the new variant. Each focused test failed once for its expected reason. The final live run supersedes the intermediate Valkey failure.

## Outcomes and retrospective

See [the evidence and limits](../sfs-1251-protection.md). The feature saves planning intent only. No automatic activation, heat collection or provider dispatch. Logs under `target/stageb` include `red.log`, `red2.log`, `greenmeta.log`, `green.log`, `live.log`, `pages.log`, `headers.log`, `quota.log`, `vfslast.log`, `checks.log` and `cleanup.log`. The two disposable projects were removed after the live checks.

## Commands

The live tests require specifically provisioned disposable loopback services. The RustFS adapter case needs the isolated rule described in the provider qualification. The separate pagination experiment used a one-key page and an eight-page cap.

```sh
cargo test -p studiofs-meta --features redis --test tier_policy --test pg_engine_test_layout
cargo test -p studiofs-meta --features redis --test tier_policy_live -- --ignored
cargo test -p studiofs-vfs --test tier
cargo test -p studiofs --bin studiofs -- tier_cli tier_ipc negotiates_highest_common_version released_offers_can_still_collect
cargo test -p studiofs --test tier_live -- --ignored --nocapture
cargo test -p studiofs-data --test tier_provider -- --include-ignored --nocapture
cargo test -p studiofs-vfs --lib -- logical_quota_
cargo test -p studiofs-vfs --lib -- trash_rename_is_destructive_when_disabled_and_retained_when_enabled no_replace_preserves_source_for_retained_trash_view trash_view_unlink_requests_purge_and_hides_the_name
cargo test -p studiofs --test architecture_vocabulary_test
cargo fmt -p studiofs-meta -p studiofs-vfs -p studiofs --check
cargo check -p studiofs-meta --features redis -p studiofs-vfs -p studiofs
cargo clippy -p studiofs-meta -p studiofs-vfs -p studiofs --all-targets -- -D warnings
git diff --check
```

The final focused runs passed 97 distinct tests. The commands above contributed 17 local policy and layout tests, 2 controller transfers, 3 VFS policy, 4 CLI and IPC, 1 two-controller integration, 4 adapter, 7 logical quota, 3 retained trash and 56 architecture tests. Formatting, check, Clippy and whitespace checks passed. No native or released-client binaries were run.
