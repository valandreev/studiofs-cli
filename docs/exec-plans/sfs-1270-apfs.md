# Native APFS mirror (SFS-1270)

## Purpose / Big Picture

Expose backup on macOS for private local APFS directories. Preserve the existing mirror inventory, replay and attribute rules.

## Progress

- [x] Confirm the handoff commit a228e30f and inspect ADR 0022 and the Linux adapter.
- [x] Demonstrate missing macOS CLI support, implement the adapter and check refusal paths.
- [x] Exercise both controllers on an ownership-enforcing volume with disposable services.

## Surprises & Discoveries

The available external APFS mount ignores ownership. An image mount with ownership enabled failed. Keep positive qualification separate from rejection tests.

## Decision Log

Use descriptor-relative single-component operations and exact spelling checks under the existing single-writer contract. Reject unsupported targets. Preserve Linux mount handling.

## Context and Orientation

The data crate's backup_target module owns mirror-v1 and recovery. Its platform module supplies directory traversal, identity, publication and attributes. The CLI bypasses normal mount startup.

## Plan of Work

Add a macOS platform module, share identical Unix operations, then expose the command through the existing dispatcher.

## Concrete Steps

Run cargo build --locked -p studiofs --bin studiofs and inspect backup --help. Run filtered backup tests in studiofs-data and studiofs, formatting and Clippy on both packages.

## Validation and Acceptance

Require alias refusal, no symlink traversal, no writes to unsupported targets and explicit ownership enforcement. Verify recovery and offline bytes on eligible storage before release.

## Idempotence and Recovery

Use fresh disposable directories. Preserve failed evidence. Never recreate an unavailable configured target or bypass identity checks.

## Artifacts and Notes

Keep test artifacts outside source control under the assigned external fixture.

## Interfaces and Dependencies

Use the locked rustix filesystem operations and Darwin mount flags. No service protocol changes.

## Outcomes & Retrospective

On the original handoff, backup --help exited 2 and backup_cli_missing_discovery failed. A root spelling test also failed before comparing the descriptor path. The focused macOS tests then passed on external APFS, including noowners refusal, alias handling, locking, permissions, timestamp precision and pinned directory replacement. CLI parsing and both startup refusal cases passed. On ownership-enforcing APFS, run the data library filter `backup_target::` with `STUDIOFS_BACKUP_TEST_DIR` set to a private fixture parent and one test thread. All 21 tests passed. Changing the inventory mode from 0600 to 0700 initially escaped revalidation. The adapter now requires 0600 on every check.

The ignored `backup_cli_live` test in `crates/studiofs-data/tests/backup_source.rs` ran the actual binary with disposable loopback PostgreSQL 18 and Valkey 9.2.1 (AOF always) plus RustFS. Use `--features studiofs-meta/redis` and point `BACKUP_FIXTURE_BINARY` to the rebuilt executable. The first attempt correctly rejected Valkey without AOF. Both controllers passed after correcting that fixture. Checks included discovery, replacement target refusal, missing payload preservation, a throttled interruption after eight bytes, restart and convergence. Setting `BACKUP_FIXTURE_KEEP_MIRROR` retains each stopped output for offline inspection and explicit cleanup. After removing the services, each output contained the ownership marker and a single 16-byte packed file with SHA-256 `0585b9e7bc3fa88bb6b33a9791b2ae6382f50e16a42b064e258d3a156bd585c7`.

This proves a small local process-recovery scenario. Remount, power loss, network filesystems and performance with large directories remain unqualified. Exact name verification scans directory entries and relies on the exclusive writer contract.
