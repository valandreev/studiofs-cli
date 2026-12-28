# Published-file mirror

[Українська](backup.uk.md)

Use a dedicated service account, a persistent private client root, and a separate empty destination directory provisioned in advance. Run discovery once with the existing controller connection option. Discovery requires `--meta`. The shell expands `"$CONTROLLER_URL"` into a process argument, so anyone able to inspect the command line can see credentials in the URL. Run discovery only in a trusted environment with restricted process visibility. Keep secrets out of shell history and disable command tracing. The backup service itself only needs the discovered state.

**Before first use and every restart**, verify that the client state and destination are on the expected storage. For a mounted share, verify the mount point, server and share name before starting. For a dedicated disk, check the mount point and compare the filesystem UUID or volume ID with the value recorded during provisioning. Stop if either check fails. An empty directory can remain when a disk is absent. On first use, StudioFS binds to the directory it sees. The marker and saved identity protect subsequent runs. For Docker bind mounts, check the host paths before starting the container. `--mount` alone cannot detect a missing disk behind an existing directory.

Linux shell example with a provisioned local directory

```sh
set -e
export STUDIOFS_CLIENT_ROOT=/var/lib/studiofs-mirror
studiofs discover media --meta "$CONTROLLER_URL"
unset CONTROLLER_URL
exec studiofs backup media /srv/mirror --download-mbps 100
```

## Docker and service setup

- Run discovery once. On restart run only the `backup` command with the same `STUDIOFS_CLIENT_ROOT`. Keep it in the foreground under a supervisor. Neither command needs a mounted source.
- Include the linked FUSE runtime library in the image. No FUSE device or privileged mode is required. Run both commands as the same non-root UID with `--cap-drop ALL --security-opt no-new-privileges`. Allow access to the controller and configured object endpoint.
- Persist client state and output in separate private writable directories, for example siblings on a persistent data volume. For bind mounts use Docker `--mount` with existing source directories. Check access as the worker inside the container before discovery. With rootless Docker, matching numeric UIDs on the host and in the container can refer to different users.
- Keep paths and mounts stable. The service checks its marker and filesystem identity on restart. Recreating a container can change mount IDs even at the same paths. Investigate a refused binding before proceeding.

## Tested local destinations

Local mirror checks passed with PostgreSQL and Valkey on Linux, macOS and Windows. The source volume does not need to be mounted.

- **Linux** — Use a dedicated local directory or a persistent local volume in [Docker](exec-plans/backup-guide-docker.md).
- **macOS** — Install the macFUSE runtime libraries linked by the CLI. Use [local APFS](exec-plans/sfs-1270-apfs.md) with ownership enabled for the client, state and target directories. Use mode `0700`, service-user ownership and no ACLs granting others access. Disable “Ignore ownership on this volume”. Use exact stored names without symlinks. Case or Unicode collisions can block mirroring.
- **Windows** — Use a private local NTFS directory owned by the service user. Follow the [NTFS ownership and DACL requirements](exec-plans/backup-ntfs.md). Use exact path spelling without reparse points.

## Mounted network destinations on Linux

Mount the share outside StudioFS and pass the existing directory path to `backup`. Keep client state on private local storage. Leave the underlying mount point unwritable by the service user when the share is absent.

**SMB** passed a same-host test using the Linux kernel CIFS client with PostgreSQL and Valkey. Both runs verified the initial copy, a same-size rewrite, interruption, restart and offline SHA-256 hashes. Both reported `attribute_loss=true`. Check timestamps and execute permissions separately.

With an existing binding, the worker refused an absent mount without writing to the underlying directory. It rejected a changed mount ID and resumed with the original identity. Restore the original mount and investigate identity changes. Do not discard the inventory to force a new binding. Independent network outages and power loss were outside this test.

**NFS should work on Linux, but is untested.** Network destinations are unqualified on macOS and Windows. Direct FTP, FTPS and SFTP transfers are deferred.

## What reaches the mirror

Uploading file bytes to object storage does not publish a file version. Backup follows confirmed published metadata. Before unmounting a writer, especially an older client, verify that another client can read the expected version. Immediate unmount after upload can leave publication incomplete. Check the mirror separately before relying on it for recovery.

Use one process per volume and client root. Choose the same ACL principal on every run with `--principal` or `STUDIOFS_PRINCIPAL` (default `*`). Keep the mirror exclusively managed. The ordinary output contains **plaintext**. Published deletes propagate. This is per-file eventual replication with no history or whole-volume snapshots.

Only current published files and directories visible to the principal are eligible. Unpublished local writes, scratch, trash, snapshots and external BYOS data are excluded. The mirror cannot reconstruct shared metadata or ACLs. Temporary files also contain plaintext. Protect the disk and keep independent retention or snapshots outside the managed tree if you need to undo deletions or overwrites.

Reserve space for the whole new file alongside the previous good version, including logical zero-filled gaps. On `target=full`, free space outside the managed tree or expand storage. Never remove the good copy to make room.

## Reading stdout

Each JSON line reports startup, work, degradation, catch-up or shutdown. A phase of `initial` covers the first baseline. `reconcile` means a local walk and `incremental` means ordered following. The default shared payload limit is 100 Mbit/s.

- `source_cut` is the observed authorized head. `received_cut` tracks durable intake. `delivered_cut` is the last completely verified cut. `lag_versions` is their source-to-delivery distance in versions. Unknown cuts or lag can be null. Even zero lag can have outstanding repairs.
- `attribute_loss=true` means at least one mirrored file has a different modification timestamp or lost the owner execute bit. A mirror can be `current` with this warning. Check the destination before relying on timestamp precision or executable permissions. Targets must support private owner-only files.
- `pending_jobs` includes directory and removal work. `pending_files` and `pending_bytes` include active files and local moves. `current_bytes` and `written_bytes` describe the active staging attempt. These are logical lengths, not network usage. Retry counts are per process.
- Require `status=current` for a complete observed cut. On degradation inspect the error and target health. Restore missing dependencies or the original target and permissions. Never create a replacement directory at an unavailable mount path or discard the inventory to bypass identity checks.

On Linux and macOS, send SIGTERM or SIGINT. On Windows, press Ctrl+C. Restart with the same arguments and persistent directories. Interrupted copies are retried from the durable queue. A startup refusal exits nonzero. During operation the service retries failed cycles with bounded backoff.

See [ADR 0022](adr/0022-headless-published-tree-mirror.md) for the published data contract and exclusions.

## Local recovery check

Stop the backup process before comparing a stable directory with an independent list of expected relative paths and SHA-256 hashes. Include empty directories and verify file types. Exclude only the root ownership marker `.studiofs-backup` from the user data comparison. Keep that marker for future restarts. The files are readable offline using ordinary tools such as `find` and `sha256sum`.

With StudioFS and its services offline, copy verified files and directories into a separate empty recovery directory using ordinary tools. On Linux, for example, run `cp -a /srv/mirror/media /srv/mirror/side /srv/recovered/` for two known files, then compare their SHA-256 hashes with the trusted list. Leave the marker and staging files behind. Investigate unexpected entries or incomplete work before trusting a recovery point.
