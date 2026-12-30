# External attachments (BYOS)

**BYOS is unreleased.** Shipping builds refuse activation on both PostgreSQL
and Valkey. On a live mount, the feature check refuses `byos-connect` and
`byos-disconnect` with `feature_unavailable` before reading attachment
credentials. See [ADR 0024](adr/0024-byos-attachment-contract.md) for the
remaining release requirements.

The test build can show an S3-compatible bucket or prefix as a shared
read-only directory. StudioFS reads objects on demand and leaves the
originals at the source. External writes, offline access or connection,
Dropbox and Google Drive are outside the scope of BYOS v1.

Under the [BYOS exception](adr/0024-byos-attachment-contract.md), only a volume explicitly
enabled for BYOS requires BYOS-capable StudioFS 0.3.6 or later on every
client. Ordinary volumes keep the [rolling compatibility window](persisted-format-compatibility.md).

Activation is irreversible. Disconnect retires the attachment permanently.
Connecting again at the same name creates a new identity and generation.
Even after the last disconnect, all clients still need both BYOS capabilities.

## Conflicts and recovery

An offline client can create the same name another mount connects. The first
shared commit wins. A losing ordinary entry stays local with its dependent
edits. Independent writes can publish. Check `studiofs status <volume> --verbose`
for quarantined journal events, including after disconnect. Stop an incompatible
client, preserve its entire local metadata directory and payload cache together,
and reopen with a capable build. Recover the local files explicitly before
retiring the cache. There is no automatic conflict resolution or command to
clear this quarantine.

While any edits are held, the volume remains unsafe to discard. The sync
safety report includes `byos_quarantine`. A `studiofs wait-synced <path>`
request for a held file or its containing directory fails with this reason
in JSON. A completed sibling can report synced even while the volume needs
recovery. Pruning may reclaim completed journal entries. It leaves the held
entries and their local data available after restart.

## Snapshots

Mutable bucket contents are never captured. `studiofs smount` shows the
attachment roots recorded at snapshot creation as unavailable placeholders.
It never follows a later connection or reads live external objects.

## Connect and disconnect

Both commands act on a live, writable mount on the same machine. The path is an
absolute path inside that mount.

```bash
studiofs byos-connect <mounted-path> --endpoint <origin> --bucket <name> \
  [--prefix <prefix>] [--region <region>] [--credentials-file <file>|-]
studiofs byos-disconnect <mounted-path>
```

Both operations require read-write access to the parent directory. Connect
also requires a free name. It checks the source with the given keys before
changing shared metadata. It never replaces an existing entry.
Other mounts of the volume pick up the change without a remount.

Disconnect removes the shared directory and its stored keys. It does not contact
the source, so it also works when the source is gone or the keys are revoked.
External objects are not changed. Revoke the provider key yourself.

If the reply is lost, the command says that the outcome is unknown. Check
`studiofs status` before you repeat it.

## Credentials

Create a separate key pair with list and read access to the prefix only. Supply
it in one of three ways:

- `--credentials-file <file>`: the access key on the first line, the secret key
  on the second. `-` reads the two lines from standard input.
- `STUDIOFS_BYOS_ACCESS_KEY` and `STUDIOFS_BYOS_SECRET_KEY`.
- `--access-key` and `--secret-key`, as for `studiofs init`.

> **Warning.** Command-line arguments are visible to other local users in the
> process list and usually stay in the shell history. Use a private file or
> standard input on shared machines.

The keys travel to the mount over the existing authenticated local socket and
are stored encrypted in shared metadata. Status, logs and errors must omit
them.

## Status

`studiofs status <volume>` adds one line for each active attachment with its
path, ID, generation, bucket and prefix, and these fields:

| Field | Value | Meaning |
| --- | --- | --- |
| `credentials` | `present` | The keys were read and the provider has not refused them. |
| | `pending` | The keys have not been read yet. |
| | `missing` | No stored keys, for example after a restore. Disconnect and connect again. |
| | `rejected` | The provider refused the keys, or they could not be decrypted. |
| `health` | `healthy` | The last request succeeded. |
| | `unverified` | No request was needed since the mount started. |
| | `unavailable` | The last request failed. |
| | `conflict` | An ordinary entry has the same name. The entry stays visible, not the attachment. |
| | `suspended` | The attachment could not be checked against shared metadata recently. |

`skipped incompatible names` counts objects that cannot be shown as files, for
example ambiguous or invalid names, in the directories listed so far.

## Reading and copying in test builds

A seek changes the next read offset. Reading fetches only the needed 4 MiB
chunks, including a shorter final chunk. A request that crosses a chunk
boundary can fetch adjacent chunks together. A warm read can use the local
cache without another payload request. It still checks access, the attachment
generation and the current cached object identity. The mount can reuse a
successful object stat for five seconds, so an overwrite at the source can
take time to appear. Reading or closing a file does not upload it.

Projected handles request direct I/O without `keep_cache` on Linux and
macFUSE and set `DisableCache` on WinFSP. Ordinary files keep the mount's
usual file-data cache policy. The Windows and macOS paths still need native
qualification.

For an editable copy, copy the file to an ordinary directory on the volume.
That destination uses normal local writes, upload and peer publication. You can
also write a proxy next to the attachment. Moving a file across the boundary
in either direction fails. Use a copy command instead.

S3 provides no POSIX permissions. The POSIX bridges show external regular
files as `0644` so that `cp`, `cp -p` and `rsync -a` can create owner-writable
copies. For the mount owner, `access(W_OK)` and `test -w` can therefore
report that an external file is writable. Directories remain `0555`.
Every attempted change to the source, including a write-capable open,
truncation or chmod, still fails with `EROFS` on POSIX. The kernel can
return `EACCES` first when checking permissions. The Windows bridge maps
the read-only refusal to `STATUS_MEDIA_WRITE_PROTECTED`.

`O_RDONLY | O_APPEND` opens a read-only descriptor. Reads succeed and
Linux rejects `write(2)` on that descriptor with `EBADF` before it reaches
the filesystem. Both `O_WRONLY | O_APPEND` and `O_RDWR | O_APPEND` fail
at open.

For Linux applications that need to follow changes, use positioned reads.
With the default [Linux direct I/O policy](platform-bridges.md#linux-bridge-studiofs-linux-fuse),
a shared mapping fails with `ENODEV`. Private read-only mappings can succeed.
On Linux 6.18 with `STUDIOFS_FUSE_DIRECT_IO_MMAP=1`, both mapping types
worked in tests. Accessing a page after disconnect can raise `SIGBUS` even
when creating the mapping succeeded. Unmap and reopen
after a change. Bytes already faulted into an application's mapping cannot be
treated as a fresh read or recalled by disconnect.

## Limits

- Everything inside an attachment is read-only. Changes fail with a read-only
  file system or permission error.
- The first listing of a directory waits up to six seconds for the source. A
  mount runs four such waits at once and returns "try again" for more.
- After a disconnect Linux may still list the name for up to a second. Opening
  anything inside it already fails.
- Attached file ranges use a separate local cache of 5% of the cache size,
  at least 64 MiB and at most 1 GiB.
- A file or directory created at the same path at the same moment can still
  collide with an attachment. Nothing is overwritten and status shows
  `conflict`.
