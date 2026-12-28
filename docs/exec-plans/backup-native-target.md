# Native local backup targets — stand-first implementation plan

## Decision and scope

From merged main `e3b471b7`, keep the Linux gates until a native probe
passes on each platform. Flashnas has only Linux Rust targets. A mocked rename
cannot establish that the original file survives a sharing conflict, or that
identity survives close and reopen on the intended filesystem. No native
compilation or execution is recorded. Follow [ADR 0022](../adr/0022-headless-published-tree-mirror.md).

- [x] Trace destination, recovery, CLI and existing native staging helpers.
- [ ] Probe APFS and NTFS separately in private disposable local directories.
- [ ] Implement and enable only the proven backend, then repeat process recovery.

## Filesystem boundary

Keep the source reader, queue, scan authority, hashes, durable intent and
acknowledgement order shared. In [backup_target.rs](../../crates/studiofs-data/src/backup_target.rs)
the [Linux module](../../crates/studiofs-data/src/backup_target/linux.rs) isolates root and child opens, directory enumeration, identity and link counts,
locking, free space and read-only checks, sibling creation, rename, removal
and sync behind private platform functions. Route Stage cleanup,
[recovery](../../crates/studiofs-data/src/backup_target/recovery.rs) and
[managed deletion](../../crates/studiofs-data/src/backup_target/reconcile.rs)
through the same checked handles. Keep Linux openat2, statx mount ID and
serialized Id unchanged. Use a platform-specific identity representation
for new native inventories. Never truncate native IDs or adopt foreign state.

Require an existing empty root on first use. Verify the original path without
following aliases before creating state. Compare ancestor identities both ways
against the private client root, including case aliases. Pin the target and
state independently. Serialize first use with exclusive marker creation and
retain exclusive ownership through recovery and shutdown. Reopen and verify
volume, root, marker ID and nonce, source UUID and principal on restart and
recheck the path before mutation. An unavailable root, ambiguous mount,
changed marker or lost inventory must stop writes. Never create a missing
destination. Check actual directory entry spelling and identity against the
manifest. Reject aliases of reserved names, lossy conversions and collisions
without retiring either path or treating a conflict as source absence.

### Preflight before any state mutation

In [backup startup](../../crates/studiofs/src/cli/backup.rs), replace the
native canonicalize and lexical prefix checks with a read-only handle walk
of the original target and full client root before creating backup directories
or opening BackupSource. Pass both pinned roots through to Target::open_for_client.
Checking only the inventory directory misses overlap with discovery or source
state. Create and reopen each private child relative to the validated client
root. On Windows require a trusted private parent and restrictive DACLs on
backup, volume, source and inventory at creation and reopen. The Unix mode in
[create_private_dir_all](../../crates/studiofs/src/cli/utils.rs) provides no
Windows ACL guarantee. Test alias, junction and permissive ACL rejection
before any role, inventory or marker write.

For native name conflicts, detect unrepresentable components before constructing
manifest keys or descending. Report incomplete coverage, suppress inferred
deletes and continue independent representable work. Test a valid sibling
beside an invalid name and retain both prior copies on an ambiguous collision.

### macOS first, local APFS

Use the existing rustix fs dependency on macOS. Walk absolute paths one
component at a time with openat, DIRECTORY and NOFOLLOW for directories and
NOFOLLOW for leaves. Check device, inode and filesystem identity from handles
and reject nested mount crossings. Probe mount replacement detection and
reopen stability before selecting persisted fields. Check directory and
marker locking, fstatvfs and parent sync. Exercise rustix renameat_with
NOREPLACE (Apple RENAME_EXCL) and same-volume renameat for verified owned
replacement. The [Unix report helper](../../crates/studiofs/src/cli/doctor/support/pinned.rs)
opens a final component and has a link fallback. Neither suffices for this
walk or replacement. Test case and Unicode normalization aliases, including
a case-only rename and a source spelling that cannot round-trip.

### Windows second, local NTFS

Keep studiofs-data's crate-wide `forbid(unsafe_code)`. Put unsafe NT calls
and raw handle ownership in a small target-specific leaf crate with safe,
checked operations and no dependency on the CLI or mount bridge. Use only
the required subset of the existing windows 0.62 features there. Keep policy
in studiofs-data. Apply the same boundary if macOS needs calls outside safe
rustix wrappers. Extend
the pattern in [windows_stage.rs](../../crates/studiofs/src/cli/doctor/support/windows_stage.rs),
which only publishes to a vacant name. Start from a verified local volume root.
Open each counted UTF-16 component relative to its pinned parent with
NtCreateFile and FILE_OPEN_REPARSE_POINT. Inspect and reject all reparse
points, including junctions. Disallow device namespaces, streams, reserved
DOS names, separators, trailing dots/spaces, invalid encoding and short-name
aliases. Probe volume identity plus full FILE_ID_INFO, link count, available
space, read-only flags and private state ACLs. Test marker sharing and locking
with two processes, including reading the nonce while locked.

Probe NtSetInformationFile with a relative destination and separate exclusive
and verified-replace modes. Use disposition on the verified handle for
owned cleanup and deletes. Test sharing violations with the old file open,
directory rename attempts while pinned, and redb reopen. Do not assume Unix
directory locking, chmod or sync behavior. Record any directory durability
limit. Never emulate replacement by deleting first or copying to the final name.

## Acceptance and rollout

1. On each stand use a temporary sibling of the actual executable and a
   separate sentinel. Before enabling the CLI, force a root swap, parent link
   or junction, marker replacement, hard link, colliding name, second process,
   busy destination and failed replacement. Require unchanged sentinel and
   prior bytes, no fallback writes and durable pending work. Interrupt after
   staging and after rename before manifest commit. Restart and require only
   proven temporary cleanup and verified final ID and hash. Test managed move,
   empty directory removal and stale delete after recreation.
2. On flashnas the portable controls are component rejection, error mapping,
   queue and crash cases via `cargo test -j 2 -p studiofs-data --lib backup_target`.
   Keep the Linux controls green during extraction. Native probes must run
   on the corresponding stand. If safe identity or publication fails, keep
   that platform disabled and retain the failing case.
3. Gate redb/postcard and [data exports](../../crates/studiofs-data/src/lib.rs)
   with the backend. Update [command registration](../../crates/studiofs/src/cli/mod.rs),
   [early dispatch](../../crates/studiofs/src/main.rs), and
   [startup and shutdown](../../crates/studiofs/src/cli/backup.rs) together.
   Dispatch backup before ensure_winfsp_runtime_loaded and tracing. Exclude
   backup from Windows upgrade::cleanup in Cli::dispatch. Run the actual
   command without WinFSP installed and check for no bridge warning, upgrade
   cleanup or unrelated logs. Keep Unix
   SIGINT/SIGTERM and use a Windows console cancellation listener registered
   before starting work. Port [CLI tests](../../crates/studiofs/tests/backup_cli.rs)
   and run the [native local smoke](backup-pruning-and-native-smoke.md) with
   both synthetic controllers. Require graceful stop and restart.
4. Already-mounted shares need separate identity, disconnect/remount,
   lock and atomicity qualification on owner-provided paths. Keep those
   targets unsupported until tested. Direct FTP, FTPS and SFTP stay deferred.

## Preparation from merged PR 1277

- [x] Verified base e3b471b7 and traced the merged Linux target.
- [x] Characterize recovery across managed rename and overlapping roots.
- [x] Extract Linux calls and verify the portable fixture checker.
- [x] Run focused Linux tests, check and strict Clippy.

The merged Target::open_for_client already compares inventory and full client
root against the target using Linux mountinfo and descriptor identities. Keep
both checks. Native preflight still needs to happen before private state setup.
Preserve PR 1277's attr-intent alongside the rename intent, per-path requested
and observed attributes, and attribute_loss on restart and rename. A timestamp
rounding or dropped execute bit can be reported. Broader access must fail.

## Short stand handoff after backend probes

Use Python 3.11+ and an existing private disposable build directory on local
APFS or NTFS with trusted ancestors and restrictive inherited permissions.
Run the following from the checkout with the actual native test binary.
Stop if help is unavailable. The current Linux-only build cannot pass this
native gate. Use a fresh directory and synthetic controller URL for each run.
Keep credentials out of command history and evidence.

macOS

```sh
"$BIN" backup --help || exit 1
fixture=$(python3 tools/backup_native.py --prepare "$BIN") || exit 1
export STUDIOFS_CLIENT_ROOT="$fixture/client"
"$BIN" discover "$VOLUME" --meta "$FIXTURE_META" || exit 1
"$BIN" backup "$VOLUME" "$fixture/mirror output" --download-mbps 64
```

Windows PowerShell

```powershell
& $Bin backup --help
if ($LASTEXITCODE) { throw "backup unavailable" }
$Fixture = python tools/backup_native.py --prepare $Bin
if ($LASTEXITCODE) { throw "fixture failed" }
$env:STUDIOFS_CLIENT_ROOT = Join-Path $Fixture "client"
& $Bin discover $Volume --meta $FixtureMeta
if ($LASTEXITCODE) { throw "discovery failed" }
& $Bin backup $Volume (Join-Path $Fixture "mirror output") --download-mbps 64
```

The [helper](../../tools/backup_native.py) only creates fresh sibling directories
and verifies ordinary files offline. It does not provision a controller, set
Windows DACLs or publish source data. Use the synthetic publisher and final
tree in [Linux recovery](backup-recovery-linux.md). Exercise Ctrl+C during a
same-size rewrite and restart only the backup command with the original roots.
Check prior bytes, zero pending jobs, matching delivered and source cuts and
expected attribute_loss. Stop the worker and services and exclude concurrent
writers. Run `python3 tools/backup_native.py --verify "$fixture/mirror output"`
on macOS or `python tools/backup_native.py --verify "$Fixture/mirror output"`
on Windows. Retain status and hashes before removing only the disposable run.
A Linux writer with a native reader cannot satisfy this smoke.

Later, on each approved mounted SMB or NFS path, use one writer with its own
persistent local inventory. A second read-only client first caches the old
bytes and a miss for the new name. Publish replacement and rename, then
reopen and enumerate from that client within a recorded bounded window after
delivery. Require the new digest and disappearance of the old name. Record
cache settings and convergence time. Test disconnect and remount separately.

## Linux validation record

- `cargo test -p studiofs-data --lib backup_target` passed 17 cases before
  and after extraction, including the two new characterization cases.
  `cargo test -p studiofs-data --lib` passed 215 with two ignored.
- `cargo test -p studiofs-data --features studiofs-meta/redis --test backup_source backup_source_live -- --ignored --test-threads=1`
  passed both disposable loopback controller tests with RustFS. The CLI
  process case was filtered out. All three fixture containers were removed.
- `python3 -B tools/test_backup_native.py` passed both controls including the
  independent 64 MiB sample. The initial checker control failed because the
  prepare operation was absent. No native run was attempted.
- `cargo fmt --all -- --check`, `cargo check -p studiofs-data --all-targets`
  and `cargo clippy -p studiofs-data --all-targets -- -D warnings` passed.
  A test-only byte-slice lint was resolved by checking each persisted row
  using its own value type. No production behavior change was intended.
