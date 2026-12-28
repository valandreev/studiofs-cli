# Bounded published payload plans and mounted manual policy

## Purpose and context

Follow ADRs 0014, 0016, 0021 and 0023. Resolve visible stable published payloads and assign manual policy in the mount. CLI never opens metadata. Provider observations are optional and read only. A visible subtree cannot prove complete coverage of retained, hidden and external references.

## Progress

- [x] Trace diagnostics authentication, find traversal, ACLs, inode status, serving chunk rows, scratch promotion and the provider port.
- [x] Test and implement promoted inheritance and bounded published references.
- [x] Add mounted, cancelable policy operations and scoped observations.
- [x] Verify focused cases, controller parity and guard tests. Submit the local commit for independent review.

## Surprises & Discoveries

RuntimeMetaHandle defaults to no tier port. The published upload ledger stores plaintext length and is not a complete reverse index of current and retained references.

The first shared VFS fixture refused configuration while catching up. Seed the published bindings and run normal metadata sync. Both inodes then reported synced but tier policy saw two pending objects. Serving checkpoint import mirrors base into the overlay. On shared metadata, compare bounded published rows byte-for-byte with base and reject any mismatch. The live regression also edits an overlay without changing the epoch.

## Decision Log

Use conservative shared-reference protection. No object mutation on incomplete authority. Preserve policy across temporary demotion to scratch and capture the tracked parent default at first promotion.

Use a separate authenticated diagnostics v7 request with the same owner selection, path syntax and shutdown drain as find. Old mounts reject the new request. Keep JSON output to preserve unknown bytes and separate intent from observed headers. Reissue is a fresh plan. See [command examples](../manual-tier.md).

## Plan of Work

Extend the reviewed policy port for bounded reads, reuse the mounted find path walker and status safety gates, expose an authenticated request and CLI, and verify against disposable fixtures.

## Concrete Steps

Focused cargo tests for studiofs-meta, studiofs-data, studiofs-vfs and studiofs. Two build jobs, target-only temporary paths, no historical builds.

## Validation and Acceptance

Require generation rechecks, no unsafe movement, bounded cancellation, protection of aliases and explicit descendants, scope revalidation and no offline fallback.

## Idempotence and Recovery

A restart revisits the live scope, recomputes intent and skips matching selections. Cancellation cannot undo a committed change.

## Interfaces and Dependencies

Existing metadata engine, DataStore and diagnostics connection only. No new service.

## Artifacts and Notes

Keep local evidence in target/manual.

## Outcomes & Retrospective

Initial regressions covered missing scratch inheritance, missing object and inspection ports, an unrecognized socket request and CLI command, an absent requested field and the checkpoint mirror. Disposable PostgreSQL and Valkey each exercised two references to the same compressed RustFS object. One hot reference protected the object, remote bytes counted once and a changed overlay suppressed the total. This is a VFS fixture and a separate Unix socket test. Native mount acceptance, global retained-reference authority, provider mutation and residency remain outside this result.

## Validation commands

Run with two Cargo jobs, debug info and incremental compilation disabled.
The ignored cases require isolated loopback services. Never use a real bucket.

```sh
cargo test -p studiofs-meta --features redis --test tier_policy --test pg_engine_test_layout
cargo test -p studiofs-meta --features redis --lib -- scratch_explicit_promote scratch_auto_promote_emits scratch_promote_paths
cargo test -p studiofs-meta --features redis --test tier_policy_live -- --ignored --test-threads=1
cargo test -p studiofs-data --lib store::tier::
cargo test -p studiofs-data --test tier_provider
cargo test -p studiofs-data --test tier_provider -- --ignored --nocapture
cargo test -p studiofs-vfs --test tier
cargo test -p studiofs --test tier_live -- --ignored
cargo test -p studiofs --bin studiofs -- tier_ipc tier_cli negotiates_highest_common_version released_offers_can_still_collect streams_raw_filtered_matches
cargo test -p studiofs --test architecture_vocabulary_test
cargo fmt -p studiofs-meta -p studiofs-data -p studiofs-vfs -p studiofs --check
cargo check -p studiofs-meta -p studiofs-data -p studiofs-vfs -p studiofs
cargo clippy -p studiofs-meta -p studiofs-data -p studiofs-vfs -p studiofs --all-targets -- -D warnings
git diff --cached --check
```

One additional failing header regression showed that filtering malformed class names could turn an invalid value into an omitted class. Reject malformed values as unknown before interpreting RustFS defaults.

Linux results before review included 8 policy, 6 layout, 3 scratch, 2 controller transfer, 5 provider unit, 3 provider integration, 2 live provider, 2 VFS, 1 combined VFS on both controllers, 5 CLI and socket, and 56 architecture cases. The second live provider case ran the built library test binary with `--ignored --exact store::tier::tests::preserve_metadata_on_existing_ordinary_object`. Formatting, check, all-target Clippy and staged whitespace checks passed. Evidence is under `target/manual` in this checkout.
