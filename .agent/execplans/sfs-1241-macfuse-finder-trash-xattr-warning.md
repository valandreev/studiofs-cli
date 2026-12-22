# Stop the misleading setxattr warning at each macOS mount (SFS-1241)

This ExecPlan is a living document kept under `.agent/PLANS.md`.

## Purpose

Mounting a volume with recoverable trash enabled (`trash-days` above 0) on macOS logged
`WARN macFUSE callback returned error operation="setxattr" errno=102` every time. After this
change a normal mount logs no such line, and every other rejected attribute write still does.

## Cause

When a volume appears, Finder sets the 32-byte `com.apple.FinderInfo` attribute (flags `0x8`,
position 0) on `.Trashes/<uid>`. StudioFS synthesizes that directory from shared trash receipts;
it has no stored inode. `StudioVfs::set_xattr` in `crates/studiofs-vfs/src/vfs/misc_ops.rs`
therefore refuses the write with `OperationNotSupported`, which is `EOPNOTSUPP` (102) on Darwin.
With `trash-days` 0 the directory is a plain discard entry that accepts writes, so nothing is
logged. `.Spotlight-V100` and `.fseventsd` are also plain discard entries and not the source.

## Progress

- [x] Reproduce on disposable volumes and identify attribute, target and caller.
- [x] Failing regression test, then the fix and `docs/platform-bridges.md`.
- [x] Native A/B mounts and xattr readback after remount.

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

macOS 27.3 (26C62), macFUSE 5.5.0, PostgreSQL 18 and RustFS in containers. The unfixed binary
warned on 5 of 5 mounts with `trash-days` 7 (two of them with a temporary diagnostic) and 0 of 3
with `trash-days` 0. The fixed binary did not warn on 2 of 2 alternated mounts. FinderInfo,
a 100,003-byte resource fork and a `user.*` attribute read back exactly after remount.
The owner's volume was not accessed: its `trash-days` value is the one thing left to confirm.
