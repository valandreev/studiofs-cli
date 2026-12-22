# Stop the misleading setxattr warning at each macOS mount (SFS-1241)

This ExecPlan is a living document kept under `.agent/PLANS.md`.

## Purpose

Mounting a volume that has a `.Trashes` directory on macOS logged
`WARN macFUSE callback returned error operation="setxattr" errno=102` every time. After this
change a normal mount logs no such line, and every other rejected attribute write still does.

## Cause

When a volume appears, Finder sets the 32-byte `com.apple.FinderInfo` attribute (flags `0x8`,
position 0) on `.Trashes/<uid>`. StudioFS synthesizes that directory from shared trash receipts;
it has no stored inode. `StudioVfs::set_xattr` in `crates/studiofs-vfs/src/vfs/misc_ops.rs`
therefore refuses the write with `OperationNotSupported`, which is `EOPNOTSUPP` (102) on Darwin.
The projection exists whenever the volume root stores a `.Trashes` directory, whatever
`trash-days` says. A positive `trash-days` creates that directory at mount, and it stays after
trash is disabled. With `trash-days` 0 a plain `mkdir .Trashes` stores it too, in this release and
in v0.2.0. Without a stored `.Trashes` nothing is logged. `.Spotlight-V100` and `.fseventsd` are discard entries that accept attribute writes, so they are not the source.

## Progress

- [x] Reproduce on disposable volumes and identify attribute, target and caller.
- [x] Failing regression test, then the fix and `docs/platform-bridges.md`.
- [x] Native A/B mounts and xattr readback after remount.
- [x] Follow-up: the owner reported `trash-days` 0 at settings revision 1. Reproduced that state
  (trash never enabled, `.Trashes` stored) and confirmed the same fix covers it.

## Decision Log

- Keep the rejection and errno. Reporting success would claim an attribute that is not stored, and
  `ENOTSUP` (45) could start an AppleDouble fallback.
- Silence only `EOPNOTSUPP` for `com.apple.FinderInfo` on the user trash directory itself
  (`StudioVfsAdapter::set_xattr_error_log_level`). Retained entries, other attributes, other
  targets and other errors still warn.

## Validation

    cargo test -p studiofs-macfuse --lib finder_info_probe_on_user_trash_dir_is_rejected_without_warning

The test failed with `left: Some(Warn), right: None` before the fix and passes after it. For native
proof, initialize a disposable volume with `--trash-days 7`, mount it with `--foreground`, wait
15 seconds and unmount. Setting `user.x` on `.Trashes/<uid>` must still fail with 102 and warn.

## Outcomes

macOS 27.3 (26C62), macFUSE 5.5.0, PostgreSQL 18 and RustFS in containers. FinderInfo, a
100,003-byte resource fork and a `user.*` attribute read back exactly after remount. Mounts that
logged the warning, without any test write to the trash directory:

    volume state                              unfixed   fixed
    trash-days 7                              6 of 6    0 of 2
    trash-days 7, then 0                      2 of 2    0 of 2
    trash-days 0, `.Trashes` stored           2 of 2    0 of 2
    trash-days 0, no `.Trashes`               0 of 7    0 of 2

Two of the six used a temporary diagnostic build. The owner's volume was not accessed. It reports
`trash-days` 0 at revision 1, which matches the third row if its root has a `.Trashes` directory.
