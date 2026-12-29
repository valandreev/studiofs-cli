# Keep unavailable snapshot directories visible only for metadata

## Purpose and context

A captured attachment appears as a directory in a snapshot. Its name and stat remain useful, but opening its contents or reading extended attributes must report unavailable. A lease limits how long even cached entries may be returned. Keep the native admission gate closed.

## Progress

- [x] (2026-12-29 13:26Z) Traced callback paths and existing parent access checks.
- [x] (2026-12-29 13:29Z) Reproduced two VFS and three Linux callback failures with synthetic roots.
- [x] (2026-12-29 13:30Z) Shared checks in place. All 11 VFS and 3 Linux focused tests passed.
- [x] (2026-12-29 13:32Z) Linux regression, format, check and lint runs passed.

## Discoveries and decisions

FSKit delegates to macFUSE. Windows has two directory read callbacks and uses the same access bit for reading file data and listing a directory. Preserve the raw bit when distinguishing list requests from metadata opens.

## Plan of work and interfaces

Use the existing root rejection and lease fence in crates/studiofs-vfs/src/vfs.rs for a shared directory check. Apply root rejection before ordinary xattr handling in crates/studiofs-vfs/src/vfs/misc_ops.rs. Check before handle creation and cached reads in crates/studiofs-linux-fuse/src/low_level.rs and crates/studiofs-macfuse/src/adapter.rs. In crates/studiofs-winfsp/src/context.rs check list opens and both reads. Keep ordinary displaced directories working.

## Steps, validation and recovery

From the repository root run cargo test -p studiofs-vfs --lib snapshot_placeholder and cargo test -p studiofs-linux-fuse --lib snapshot_placeholder. Expect failures first and then passing tests covering unavailable roots and lease expiry. Repeat safely with fresh local fixtures. Run scoped check and Clippy, formatting and diff checks. Native tests need separate authorization.

## Outcomes and artifacts

The initial VFS run passed 9 and failed 2 because listing xattrs returned an empty list for inaccessible roots. The initial Linux run failed all 3 tests because open succeeded, a cached page survived expiry and stale directory attributes masked a hidden parent. The same filters now pass. The bridge fixture uses the test-utils feature and the existing read-only constructor. An atomic flag expires the lease without timing assumptions.

On macOS run cargo test -p studiofs-macfuse --lib --features fskit-tests snapshot_placeholder with the required macFUSE framework. On Windows run cargo test -p studiofs-winfsp --lib snapshot_placeholder with WinFSP installed. Neither command proves a mounted path. The public native gate remains closed.

Final Linux regression runs include the focused cases. Run these commands from the repository root.

    cargo test -p studiofs-linux-fuse --lib -- snapshot_placeholder directory_ xattr capability
    33 passed
    cargo test -p studiofs-vfs --lib -- snapshot_placeholder snapshot_catalog_roots_public xattr_ capability_observation
    24 passed
    cargo test -p studiofs-bridge --lib snapshot_placeholder
    1 passed
    cargo check -p studiofs-vfs -p studiofs-linux-fuse -p studiofs-macfuse -p studiofs-winfsp
    cargo clippy -p studiofs-vfs -p studiofs-linux-fuse -p studiofs-macfuse -p studiofs-winfsp --all-targets -- -D warnings
    cargo fmt -p studiofs-vfs -p studiofs-linux-fuse -p studiofs-macfuse -p studiofs-winfsp --check
    git diff --check

Revised after verification to record the failures, regression counts and platform prerequisites. Linux builds exclude the macOS and Windows callback implementations.
