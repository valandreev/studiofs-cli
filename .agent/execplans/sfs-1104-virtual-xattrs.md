# Read one inode's sync status through extended attributes

This living ExecPlan follows .agent/PLANS.md for SFS-1104 on d6a8fcacd890248347c34477412a3d42d96fbac6.

## Purpose / Big Picture

A script on Linux FUSE or macFUSE can request user.studiofs.sync_state, logical_bytes, cached_bytes or pending_bytes using the same prefix. The response describes the named file, directory or link on the current mount. Copy tools cannot discover or set these names.

## Progress

- [x] 2026-12-26 15:22 UTC. Verified the base, read SFS-1104 and ADR 0016 and traced both bridges, the scratch marker, ACL checks, inode observations and invalidation.
- [x] 2026-12-26 15:24 UTC. Four VFS tests and one Linux test failed against the original implementation.
- [x] 2026-12-26 15:28 UTC. Implemented reserved names, shared POSIX error mapping, fresh state and memoized byte counts. Reproduced and fixed stale size for ignored files.
- [x] 2026-12-26 15:30 UTC. Passed 98 VFS tests, five Linux tests and ten POSIX tests. Traced macFUSE statically.
- [x] 2026-12-26 15:31 UTC. Passed check, strict all-target Clippy, formatting and staged diff validation. Inspected the staged patch.

## Surprises & Discoveries

Both adapters call the same POSIX error conversion. The old scratch marker used a synthetic access denial which maps to EACCES. Ordinary access denials must keep that result.

## Decision Log

2026-12-26, Codex. Use a distinct reserved mutation error and map it to EPERM in the shared POSIX adapter. Keep existing read access checks. Render unavailable counts as ASCII unknown, following ADR 0016's missing evidence rule. Keep up to 1,024 inode snapshots of all three counters under the existing attribute cache lock. This shares invalidation without nesting locks. Concurrent misses reuse the first admitted result until its original deadline.

## Outcomes & Retrospective

The initial Linux probe returned errno 13 instead of 1. VFS probes returned absent values and the size probe exposed a six-byte stored value. With live counters but no memo, a queued upload changed a seven-byte unknown response to 123 between calls. With the memo, an ignored write still showed 0 after accepting five bytes. In crates/studiofs-vfs/src/vfs/ignored_entries.rs, update_ignored_entry now retires the observation after releasing the registry lock. Mounted Linux and macOS acceptance is separate.

## Context and Orientation

An inode identifies one filesystem entry independently of its path. An extended attribute (xattr) is a named byte string. Both bridges call StudioVfs in crates/studiofs-vfs/src/vfs/misc_ops.rs for size and data. The synchronous inode_sync_status and inode_byte_counts in crates/studiofs-vfs/src/vfs/path_status.rs already sample local state. AttrReadCache in crates/studiofs-vfs/src/vfs.rs retires per-inode observations on change and all observations on reset.

## Plan of Work

First add virtual_xattr tests under crates/studiofs-vfs/src/vfs/path_status/tests and a Linux SessionState test in crates/studiofs-linux-fuse/src/low_level.rs. Then intercept reserved names before storage, preserve the scratch marker and filter both lists. Handle reserved errors in crates/studiofs-vfs/src/bridge.rs and crates/studiofs-bridge/src/posix.rs. Finally add a bounded least-recently-used byte cache under AttrReadCache. Sample outside the guard and compare the original observation before admission. Exercise changes and expiry without sleeping.

## Concrete Steps

From the repository root set CARGO_PROFILE_DEV_DEBUG=0, CARGO_INCREMENTAL=0, CARGO_BUILD_JOBS=5 and CARGO_NET_OFFLINE=true. Use a local target directory. Run these before and after implementation.

    cargo test --offline -p studiofs-vfs --lib virtual_xattr
    cargo test --offline -p studiofs-linux-fuse --lib virtual_xattr

Run broader focused controls below, then check all changed packages and inspect the diff.

    cargo check --offline -p studiofs-vfs -p studiofs-bridge -p studiofs-linux-fuse
    cargo clippy --offline -p studiofs-vfs -p studiofs-bridge -p studiofs-linux-fuse --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check
    git diff --cached --check

## Validation and Acceptance

The new tests should first fail on absent values, exposed stored names or the wrong errno. Require all to pass with matching size and value, no trailing newline, zero non-regular counts, a fresh state and an invalidated byte snapshot after writes. Check macFUSE forwarding statically. No live mount or service is used.

## Idempotence and Recovery

Repeat with fresh temporary fixtures under target. Reuse existing build outputs. No storage migration, remote change or service startup is needed.

## Artifacts and Notes

Logs are under target. The baseline lock_order::tests command passed 15 tests. The combined virtual_xattr command first failed five tests. After correcting an edit that initially failed to compile, the first implementation test run passed six tests and failed one probe consistency assertion. The VFS memo run passed five tests and failed one ignored file assertion. The first command reproduced the original failures. The remaining controls passed after both fixes.

    cargo test --offline -p studiofs-vfs -p studiofs-linux-fuse --lib --no-fail-fast virtual_xattr
    cargo test --offline -p studiofs-vfs --lib -- path_status virtual_xattr xattr_ lock_order::tests scratch_read_write_unflushed_truncate_setattr_xattrs_and_acl ignored_entries::tests targeted_attribute_invalidation_keeps_unrelated_observation_admissible semantic_invalidation_rejects_inflight_attribute_observation --test-threads=3
    cargo test --offline -p studiofs-linux-fuse --lib -- xattr --test-threads=3
    cargo test --offline -p studiofs-bridge --lib posix::tests

The final controls exercised nine VFS virtual xattr tests and one Linux adapter test. In crates/studiofs-macfuse/src/adapter.rs, the callbacks forward literal names through StudioVfsAdapter and apply position offsets to the result, and xattr_mutation_err_to_errno delegates non-missing errors to the shared POSIX mapping.

## Interfaces and Dependencies

Keep the StudioVfs xattr API and its optional byte and size results. Use the existing lru dependency and the local path observations. No IPC or platform activation changes.

Initial revision records the scope and intended verification before editing code.

Second revision records the memo and ignored-file failures, fixes and local controls.

Final revision records the check commands and the green rerun of the combined virtual_xattr filter with -- --test-threads=3. Nine VFS tests and one Linux adapter test passed. The requested independent Gemini Full Access review remains pending because the parent runtime could not grant that access.
