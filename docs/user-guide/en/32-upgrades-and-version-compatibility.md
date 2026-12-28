# 32. Upgrades and Version Compatibility

A volume is shared by every computer that mounts it, so one computer's StudioFS version can affect the others. This chapter explains how to check before you upgrade, how to read the report, and what to do when a computer cannot use a volume.

**First update from a source build of 0.3.0 on Ubuntu 26.04 (ABI 4).**
Skip `studiofs upgrade` this once. The old updater selects the ABI 3 archive
even on an ABI 4-only system. Unmount first. Manually install
the verified ABI 4 archive for your architecture. Confirm
the installed hash and `studiofs --version` before resuming normal updates.

**Ubuntu 24.04 breaking change — before upgrading.** A previous binary may
mount with `STUDIOFS_LINUX_FUSE_WORKER_THREADS` set. The Rocky-built ABI 3
package rejects that override at mount time even if `--version` succeeds.
Unset it in the launch environment only if limiting idle workers alone is
acceptable. Peak memory use can rise. If you need a hard worker cap, keep
the working binary or build locally with libfuse headers ≥ 3.12.

Check `uname -m` (x86_64 or aarch64), `getconf GNU_LIBC_VERSION` and
`ldconfig -p | grep libfuse3`. Use the distribution default only for a
fresh installation.

For upgrades, run `readelf -dW /path/to/studiofs` (from `binutils`) with
the actual path of the working executable. Match its ELF `NEEDED` entry
(`libfuse3.so.3` or `libfuse3.so.4`) even if both libraries are installed.
Stop if the dependency is missing or ambiguous.

| System | Suffix | System requirements |
| --- | --- | --- |
| Rocky Linux 9.4+ (9.x), Ubuntu 24.04 | `-linux-gnu.tar.gz` | `libfuse3.so.3`, FUSE ≥ 3.10.2, glibc ≥ 2.34 |
| Ubuntu 26.04 | `-linux-gnu-fuse4.tar.gz` | `libfuse3.so.4`, FUSE ≥ 3.18.2, glibc ≥ 2.43 |

If the loader reports missing
`FUSE_*`, `GLIBC_*` or library errors, check the archive and install the
distribution's FUSE packages. Never symlink between ABIs. If verification
fails, keep the existing binary and download the matching files again.

From 0.3.0, check the [local executable](../../releases.md#update-the-installed-binary) with `studiofs upgrade --check` and install a newer stable release with `studiofs upgrade`. Use `studiofs mupdate <volume>` for metadata.

Two rules apply to every upgrade:

- Check first. Run the read-only report on each computer before you change anything.
- Never reinitialize a volume or clear its local cache to "fix" an upgrade. Local cache holds changes that may not be on the shared volume yet.

The support window starts at StudioFS 0.2.5. When a minor line changes the schema, clients on the previous minor line retain read-write access throughout the new line. Only 0.2.5 and later patches count in the 0.2 line. StudioFS 0.3.0 upgrades only from 0.2.5 or later on PostgreSQL and 0.2.7 or later on Valkey. If you use StudioFS 0.2.0–0.2.4 with PostgreSQL, install 0.2.5 first. See the [release support matrix](../../persisted-format-compatibility.md#version-and-operation-support-matrix).

## Operator checklist

1. **Inventory.** Record each computer’s version, client root and cache path, including offline computers. Identify the backend, volumes and Janitors.
2. **Preflight.** Check sessions, pending migrations and local changes as described below.
3. **Back up.** Verify the backend backup, encryption keys and referenced S3 objects. Record snapshot IDs with `studiofs snapshot myvolume list`. Keep a copy of the 0.2.8 program if planning the historical rollback below.
4. **Roll out in stages.** For format 7, follow the [rolling procedure](#staged-rollout-of-new-clients). For PostgreSQL formats 5 and 6, use [0.2.5 first](#upgrading-a-volume-from-02x-to-025).
5. **Plan activation separately.** Check [feature blockers](#planning-a-feature-activation) and [rollback limits](#rollback-limits) before changing any requirements.

## Check before you upgrade

With the target 0.3.x version installed, run these commands on each computer in turn. If you customized `--cache-dir`, pass the same path to both commands and to the mount. Neither one changes anything. Both need the volume unmounted on the computer where you run them: a mount holds the local metadata lock, and the commands then tell you to unmount instead of reading. Other computers can keep the volume mounted; they show up under *Sessions*.

```bash
studiofs compatibility myvolume
studiofs mupdate myvolume --dry-run
```

`studiofs compatibility` reads the local metadata and shared metadata on PostgreSQL or Valkey. It tells you what this version of StudioFS can do with the volume. `studiofs mupdate myvolume --dry-run` shows the same report after the list of schema migrations that an upgrade would apply.

The shared metadata check has a 45-second timeout. The Valkey server probe runs separately. If they time out, nothing was changed. Run them again.

## Read the report

Read *Overall* and the separate *Rolling upgrade* and *Rollback to 0.2.8* decisions. Valkey also has a *Redis server* check. This shortened example from 0.2.5 shows a volume that requires a writer that neither this computer nor another connected computer has, an expired session, and two unpublished local changes:

```text
Client
  Build:              0.2.5
  Volume format:      7..=7
  Write requirement:  up to 1
Volume
  Local format:       7
  Shared format:      7
  Policy:             epoch 3, write requirement 1 (publishes up to 1)
Operations
  bootstrap    allowed
  replay       allowed
  publication  blocked: write_capability_missing (table.future_writer.v1) — upgrade StudioFS to a release that supports this volume
  checkpoint   blocked: write_capability_missing (table.future_writer.v1) — upgrade StudioFS to a release that supports this volume
  maintenance  allowed
Sessions
  active 1, expired 1
  3f2a9c1e build 0.2.5 epoch 1: missing capabilities: write:table.future_writer.v1 — upgrade or unmount that client
  5b7d0a42 build 0.2.5 epoch 2: expired
Local
  Layout:             6
  Unpublished events: 2
  Local version:      8 (shared head 10)
  Unsafe pending:     yes; these changes are not on the shared volume yet
Overall: compatible_ro
  reason: write_capability_missing (table.future_writer.v1)
Actions
  - upgrade StudioFS to a release that supports this volume
  - upgrade or unmount that client
  - do not reinitialize or clear this cache; mount it with a compatible release so it publishes, or keep it until upgraded
```

What each part tells you:

- **Client** is this computer's StudioFS version and the range of volume formats it supports.
- **Volume** shows the format on this computer's local cache and on the shared volume. *Policy* is the rule set the volume follows. *Epoch* goes up by one each time the rules change.
- **Operations** lists what this computer may do: `bootstrap` (start serving the volume), `replay` (apply other computers' changes), `publication` (send your changes to the shared volume), `checkpoint`, and `maintenance` (cleanup and deletion). A blocked line gives the reason and the action.
- **Sessions** lists every computer that has connected to the volume, with its StudioFS build. Use it to see which releases share the volume. A session that lacks a capability the volume needs gets an action. A capable session on an older rule epoch shows `stale epoch (current N); refreshes on its next heartbeat` and needs nothing from you. An `expired` session is not connected now.
- **Local** shows changes this computer has made that are not yet on the shared volume. `Layout` is `unknown` on a cache that still needs `studiofs mupdate`.
- **Overall** is the summary, and **Actions** is what to do next.

### Overall values

| Overall | Meaning |
|---|---|
| `compatible_rw` | This computer can mount, read, and publish changes. |
| `compatible_ro` | This computer can mount and read, but its changes cannot be published yet. Its local work waits. |
| `needs_migration` | The volume or this cache must be upgraded with `studiofs mupdate` first. |
| `upgrade_required` | This StudioFS version is too old for something on the volume. Install a newer release. |
| `incompatible` | The volume predates every supported release, or its rule record is gone (`volume_policy_missing`). Do not reinitialize anything. Recover the authoritative metadata, or restore the volume with the release that wrote it. |
| `unknown` | The volume record is missing, or the schema could not be confirmed (`schema_history_unverified`, `schema_migrations_pending`). Read the printed reason and *Actions*. Check that this cache points at the right server and volume. Check access and retry. |

### The four explicit actions

When something needs attention, the *Actions* list names it; for a healthy volume it shows `none`. Follow the row that matches:

| If the report says | Do this |
|---|---|
| A missing feature, such as `write_capability_missing` or `read_capability_missing` | Install a StudioFS release that supports the volume. Do not mount with an older release. |
| `needs_migration`, `volume_format_needs_migration`, `schema_component_missing`, or `local_format_outdated` | Stop the rollout. For formats 5 and 6, follow the 0.2.5 procedure below. For a newer layout, back up and follow the instructions for that specific migration. |
| A session with `missing capabilities` | Upgrade that computer, or unmount it. A session that is only on a stale epoch refreshes by itself on its next heartbeat. |
| Unsafe local pending data (unpublished events above zero) | Do not reinitialize or clear this cache. Mount it with a compatible release so it publishes. If you cannot do that yet, keep the cache until this computer is upgraded. |

### If Rolling upgrade or Rollback to 0.2.8 is blocked or unknown

If *Rolling upgrade* is blocked or unknown, stop, resolve the cause and repeat the checks. A blocked or unknown *Rollback to 0.2.8* alone does not block a forward upgrade. If you intend to roll back, stop unless that decision is `ready` and all [rollback requirements](#rollback-limits) are met.

| Reason | Action |
|---|---|
| `dirty_cache`, `unpublished_events`, `cache_counters_unchecked`, `metadata_counters_unchecked`, `staged_payloads_unchecked` | Reopen the original cache with the last compatible client. Wait for both uploads and metadata acknowledgements. Zero unpublished events alone is insufficient. Check the cache path and permissions. |
| `cache_not_last_used`, `last_cache_unverified`, `local_revision_unchecked` | Pass the `--cache-dir` the last writable mount used and verify the stopped client root and local layout. For the historical rollback check, if no 0.3.x mount record exists yet, mount once with 0.3.0 and unmount cleanly, or stay on 0.3.0. |
| `sessions_unchecked`, `active_session_incompatible`, `volume_policy_unchecked`, `schema_history_unverified` | Restore access to the metadata server and verify the volume, permissions and migration history. Resolve incompatible active sessions as above. |
| `schema_migrations_pending` | Review the dry run. A normal 0.3.0 rollout needs no migration. Never force an unexpected step. |
| `compatible_checkpoint_missing` | Have a compatible client publish a serving checkpoint. Preserve unknown events and use a release that understands them. |
| `redis_server_read_only`, `redis_server_unsupported`, `redis_admission_unchecked` (Valkey) | Restore connectivity, credentials and write access. Check the server version, mode and [durability settings](33-valkey-a-metadata-server-without-postgresql.md). A newer component needs a newer client. A damaged registry or mismatched library needs backend recovery. |
| Maintenance denied, unsupported snapshot or `EIO` reading an object | Stop cleanup, preserve the snapshot and original objects, and use a compatible reader or maintenance client. |
| `rollback_boundary_crossed` or a refusal for a named version | Keep the compatible binary and cache. Do not lower a revision or bypass the check. |

## Upgrading a volume from 0.2.x to 0.2.5

Volumes written by StudioFS 0.2.0 to 0.2.4 use format 5 or 6. They must be adopted into the 0.2.5 format before 0.2.5 can mount them. Plan this as a short, planned change:

1. Use `studiofs status myvolume` with the old release to record the `Metadata` file and the `Root` under `Local Cache`. For a logical backup, use the dump command from the release that last opened the volume.
2. Stop every mount and Janitor sharing the PostgreSQL database. Back up the database and each stopped client root together with its payload cache.
3. Install **0.2.5**. On each stopped cache, run these commands with that binary:

```bash
studiofs upgrade myvolume --dry-run
studiofs upgrade myvolume
```

If you customized `--cache-dir`, add the same path to both commands, for example `studiofs upgrade myvolume --cache-dir <cache-path>`. Otherwise 0.2.5 looks for the payload index in the default cache and leaves the original one unchanged.

Wait for format 7 on every cache before remounting. A cache still on the old format reports `local_format_outdated`. Older writers cannot publish after adoption. Keep their local changes. The database-wide `payload_gc` schema moves to version 2. Update Janitors for all volumes in that database. Adoption leaves retention unchanged.

### If the upgrade is interrupted

Stop any process holding the metadata file. Repeat the same 0.2.5 command. Committed migrations remain applied and failed transactions roll back. Keep the original cache.

## Staged rollout of new clients

On either backend, leave other computers mounted with their own client roots and caches. Keep the same backend and Valkey prefix. Repeat these steps on one computer at a time. Replace `Z:` with your mount point.

### Direct patch upgrade within 0.3.x

After 0.3.5 is published, you can go directly from 0.3.0 or 0.3.4 to 0.3.5.

1. Close writers and [confirm synchronization](17-unplug-safely-studiofs-umount.md#wait-for-synchronization-to-be-confirmed). Verify the latest file contents on a peer before unmounting. An upload alone does not confirm metadata publication.
2. Unmount locally. Back up the stopped client root and any separate cache together. Keep both at their original paths.
3. Verify the package checksum and install the stable release for your OS, architecture and applicable FUSE ABI. Follow the manual ABI 4 installation exception at the start of this chapter for source-built 0.3.0 on Ubuntu 26.04. Verify the installed version with `studiofs --version`.
4. While unmounted, use 0.3.5 to run the read-only checks `studiofs compatibility myvolume` and `studiofs mupdate myvolume --dry-run`. If you mounted with `--cache-dir`, pass that exact path to both commands. Require `Overall: compatible_rw`, `Rolling upgrade: ready` and no pending migrations. Otherwise stop. Never force a migration, activate irreversible changes or clear the cache to proceed.
5. Remount with the same cache path. Read an existing file and verify changes to a test file in both directions with a peer before moving on.

### Historical rollout from 0.2.x to 0.3.0

1. Close writers and [confirm synchronization](17-unplug-safely-studiofs-umount.md#wait-for-synchronization-to-be-confirmed). Run `studiofs umount Z:`. Copy the stopped client root and any separate payload cache together.
2. With the installed **0.2.x** binary, run `studiofs compatibility myvolume` and `studiofs upgrade myvolume --dry-run`. Check the backend, format 7, local layout, sessions and unpublished events. Resolve blockers first. These older reports read only the metadata. They do not check the payload cache or pending uploads, so they cannot replace the synchronization check on the original mount in step 1.
3. Install 0.3.0 on this computer, preserving both paths. Run the two [checks above](#check-before-you-upgrade). Require `Overall: compatible_rw`, `Rolling upgrade: ready` and no pending migrations. Leave features that would exclude supported clients inactive.
4. Run `studiofs mount myvolume Z: -d`. Read an existing file. Create, overwrite, rename and delete a test file. Verify changes in both directions with an older peer. Remount that peer and check the files before upgrading it.

## Planning a feature activation

Some newer features need an explicit cutover in phases. Expand and migrate prepare the volume. Activate makes the capability required, and Contract finalizes retirement. A feature's release notes specify whether `deactivate` can reverse its activation before Contract. Run the dry run for each phase first. For Activate, `--role` (`read`, `write`, or `maintain`, repeatable) selects what the feature becomes required for. The feature's release notes name the roles.

```bash
studiofs mupdate myvolume --feature <feature-name> --phase activate --role write --dry-run
```

The dry run lists the blocking sessions, the unpublished local work, and the rollback boundary. Do not run the real cutover until the dry run shows no blockers: upgrade or unmount each blocking computer first, and let each one publish its unpublished changes. The `--accept-offline-clients` option is an explicit decision for an offline computer that lacks the feature. That computer is fenced when it reconnects, and any changes it still holds unpublished cannot be sent to the volume.

## Interrupted or stuck upgrades

After a crash or a metadata or S3 outage, restore service and check which binary is installed with `studiofs --version`. Preserve both local paths. Repeat preflight with that version before retrying the mount. Repeat any cutover dry run because sessions may have changed.

## Rollback limits

Rollback requires local revision 6, format 7, write requirement 1, a readable checkpoint and compatible replay. The payload index must be supported and clean, with known counters and no staged data. A committed incompatible layout or encoding rules out binary rollback.

1. Close writers, confirm synchronization, unmount and copy the stopped files as in step 1 above.
2. **Before replacing 0.3.0**, run `studiofs compatibility myvolume` with the original `--cache-dir` if customized. Require `Rollback to 0.2.8: ready`. This checks the clean cache recorded by the last writable 0.3.x mount. A different cache is blocked. No record means unknown. In either case stop and preserve the cache.
3. Reinstall 0.2.8 and remount that same cache on the same backend. Repeat the file checks. Leave additive schema changes in place. Never use an older migrator to undo them.

For a lost or damaged cache proven clean, use a fresh client root and separate cache for discovery. Verify the volume identity and peer data. Discovery cannot recover unpublished work. Format-7 adoption cannot be undone. After irreversible activation or Contract, recovery requires a consistent backup and matching release. Later changes may be lost. See [rollback limits](../../persisted-format-compatibility.md#rollback-limits).

## StudioFS 0.2.7 and Valkey volumes

Clients before 0.2.7 reject `redis://` and `rediss://`. Update all computers before moving to Valkey. Changing backends requires a separate [dump and load with all clients stopped](33-valkey-a-metadata-server-without-postgresql.md). Rolling back the program to 0.2.8 keeps the Valkey volume in place.

## Status is local only

When the volume is not mounted, `studiofs status myvolume` includes a short compatibility section before *Local Cache*. These lines come only from this computer's local metadata and add no metadata-server or object-store call:

```text
Compatibility (local only)
──────────────────────────
  Volume format:       7 (this client supports 7..=7)
  Unpublished events:  2
  Shared check:        run `studiofs compatibility myvolume`
```

For the shared view, run `studiofs compatibility myvolume`.

---

[Contents](README.md) · [Українська](../uk/32-upgrades-and-version-compatibility.md) · [← Previous](31-scratch-layer-and-studiofsignore.md) · [Next →](33-valkey-a-metadata-server-without-postgresql.md)
