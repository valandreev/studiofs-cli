# Published-file mirror

[Українська (draft)](backup.uk.md)

Use a dedicated service account, a persistent private client root, and a separate empty local directory provisioned in advance. Run discovery once with the existing controller connection option. Discovery requires `--meta`. The shell expands `"$CONTROLLER_URL"` into a process argument, so anyone able to inspect the command line can see credentials in the URL. Run discovery only in a trusted environment with restricted process visibility. Keep secrets out of shell history and disable command tracing. The backup service itself only needs the discovered state.

```sh
export STUDIOFS_CLIENT_ROOT=/var/lib/studiofs-mirror
studiofs discover media --meta "$CONTROLLER_URL"
unset CONTROLLER_URL
exec studiofs backup media /srv/mirror --download-mbps 100
```

Keep this process in the foreground under a supervisor. In a Linux container, persist the client root and output separately at stable paths, pass the client root environment variable and use the backup command directly as the service process. Give the account access to those directories and the configured services. No FUSE device, mount capability or privileged mode is needed. The root marker and filesystem identity are checked on restart. A changed mount identity can require operator intervention.

The macOS adapter is experimental. It requires local APFS with ownership enabled for the client, state and target directories. Provision them with mode `0700`, owned by the service user, without ACLs granting other users access. Use the exact stored spelling of each path and avoid symbolic links. A volume mounted with “Ignore ownership on this volume” is refused. Case or Unicode aliases that collide on the destination cannot be mirrored safely. Do not share the directories with other writers. A [local macOS recovery check](exec-plans/sfs-1270-apfs.md) covers both controllers. Remount and power-loss behavior remain unqualified.

Use one process per volume and client root. Choose the same ACL principal on every run with `--principal` or `STUDIOFS_PRINCIPAL` (default `*`). Keep the mirror exclusively managed. The ordinary output contains **plaintext**. Published deletes propagate. This is per-file eventual replication with no history or whole-volume snapshots.

## Reading stdout

Each JSON line reports startup, work, degradation, catch-up or shutdown. A phase of `initial` covers the first baseline. `reconcile` means a local walk and `incremental` means ordered following. The default shared payload limit is 100 Mbit/s.

- `source_cut` is the observed authorized head. `received_cut` tracks durable intake. `delivered_cut` is the last completely verified cut. `lag_versions` is their source-to-delivery distance in versions. Unknown cuts or lag can be null. Even zero lag can have outstanding repairs.
- `attribute_loss=true` means at least one mirrored file has a different modification timestamp or lost the owner execute bit. A mirror can be `current` with this warning. Check the destination before relying on timestamp precision or executable permissions. Targets must support private owner-only files.
- `pending_jobs` includes directory and removal work. `pending_files` and `pending_bytes` include active files and local moves. `current_bytes` and `written_bytes` describe the active staging attempt. These are logical lengths, not network usage. Retry counts are per process.
- Require `status=current` for a complete observed cut. On degradation inspect the error and target health. Restore missing dependencies or the original target and permissions. Never create a replacement directory at an unavailable mount path or discard the inventory to bypass identity checks.

Send SIGTERM or SIGINT for shutdown. Restart with the same arguments and persistent directories. Interrupted copies are retried from the durable queue. A startup refusal exits nonzero. During operation the service retries failed cycles with bounded backoff.

See [ADR 0022](adr/0022-headless-published-tree-mirror.md) for the published data contract and exclusions.

## Local recovery check

Stop the backup process before comparing a stable directory with an independent list of expected relative paths and SHA-256 hashes. Include empty directories and verify file types. Exclude only the root ownership marker `.studiofs-backup` from the user data comparison. Keep that marker for future restarts. The files are readable offline using ordinary tools such as `find` and `sha256sum`.

The Linux executable currently links the FUSE runtime library even though backup needs no FUSE device. Include the library in the container image. No SMB or NFS qualification is implied. Direct FTP, FTPS and SFTP transfers are deferred.
