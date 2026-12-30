# External attachments (BYOS)

**BYOS is unreleased.** Shipping builds refuse activation on both PostgreSQL
and Valkey. On a live mount, the feature check refuses `byos-connect`,
`byos-refresh` and `byos-disconnect` with `feature_unavailable` before reading
attachment credentials. See [ADR 0024](adr/0024-byos-attachment-contract.md) for the
remaining release requirements.

The planned feature would show an S3-compatible bucket or prefix as a shared
read-only directory. StudioFS would read objects on demand and leave the
originals at the source. External writes, offline access or connection,
Dropbox and Google Drive are outside the scope of BYOS v1.

Under the [planned compatibility policy](roadmap.md), only a volume explicitly
enabled for BYOS would require BYOS-capable StudioFS 0.3.6 or later on every
client. Ordinary volumes keep the [rolling compatibility window](persisted-format-compatibility.md).

The following command, status and limit descriptions cover the unreleased
design. Native macOS and Windows behavior still needs qualification.

## Connect, refresh and disconnect

Use an absolute path in a live mount on this machine. Connect and disconnect
require a writable mount. Refresh also works on a read-only live mount for
an attachment you can read. Snapshot mounts refuse all three commands.

```bash
studiofs byos-connect <mounted-path> --endpoint <origin> --bucket <name> \
  [--prefix <prefix>] [--region <region>] [--credentials-file <file>|-]
studiofs byos-refresh <mounted-path>
studiofs byos-disconnect <mounted-path>
```

Connect and disconnect require read-write access to the parent directory. Connect
also requires a free name. It checks the source with the given keys before
changing shared metadata. It never replaces an existing entry.
Other mounts of the volume pick up the change without a remount.

For the first activation on a PostgreSQL database, schedule a quiet
maintenance window with snapshot operations paused. StudioFS installs
the optional snapshot columns, checks and partial index in one transaction.
These tables have at most one row each per snapshot. The scan can still
take time on a database with a large history. Each lock wait is limited
to two seconds, with no two-second guarantee for the entire installation.
On a lock conflict the transaction rolls back. Retry connect when the
database is quiet.

After an upload completes, open a new listing or look up the name again.
Directory and file metadata are cached for up to five seconds on each mount.
Run `studiofs byos-refresh` on the attachment root to clear this mount's
listings, file metadata and omission report immediately. The next access
contacts the provider. The attachment name accepts the same case and
canonical Unicode equivalents as disconnect. A listing or metadata request
that crosses refresh can retry once within its original deadline.
A refresh preserves attachment identity and leaves the source and other
clients unchanged. Reopen or rewind an existing directory stream to start a
fresh listing.

Disconnect removes the shared directory and its stored keys. It does not contact
the source, so it also works when the source is gone or the keys are revoked.
External objects are not changed. Revoke the provider key yourself.

If a connect or disconnect reply is lost, the outcome is unknown. Check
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

`skipped incompatible names` counts hidden children in the last complete
listing of each directory visited since refresh or reconnection. After 64
distinct directories, status marks this count as partial. It covers the
first 64 visited directories in relative path order, including those with
no omissions. Repeating a listing replaces that directory's count.
Both sides of a file/directory conflict count separately. All spellings in
a case or canonical Unicode collision are hidden from listing and lookup.
A unique spelling keeps the original object key. See the
[entry name rules](platform-bridges.md#entry-name-rules).

Status includes up to eight examples per attachment in directory order.
Each gives a reason and a relative path, with a trailing slash for a directory.
Bytes outside ASCII letters, digits and `-._/` use `%HH` escapes. For example,
`bad%3F` ends in a question mark. Long examples end in `...` and take at most
160 bytes including the reason.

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

## Disconnect and maintenance in test builds

Once a mount applies disconnect, fresh opens fail. Even a warm read through
an existing handle must pass the check for its original attachment ID and
generation. Reconnecting another prefix under the same name does not
redirect that handle. A peer cut off from metadata can learn about a
disconnect only after reconnecting. Bytes already returned to the application
remain in its possession.

The mount requests native invalidation of the parent and attachment entry
when membership changes. Refresh also invalidates the local root listing.
On Windows, the notification includes directories and files the mount has
already seen under that root. WinFSP processes up to 256 targets per batch
without listing the source. The operating system and application control
when a view is repainted.
Removing a binding makes its ranges inaccessible immediately. A background
worker removes disk chunks in batches. After a crash or an offline detach,
the next mount uses a verified active set to resume cleanup.

Snapshots capture an unavailable directory at the attachment name. Browsing
it cannot reach the live provider. Only ordinary volume data, including files
copied out of the attachment, contributes to logical quota. Snapshot cleanup,
janitor, garbage collection, fsck and full volume destruction have no
authority to change the source.

## Limits

- The root and everything inside it are read-only. The VFS refuses changes
  with `EROFS` or `STATUS_MEDIA_WRITE_PROTECTED`. A kernel may deny a change
  earlier with `EACCES` based on mode bits. Flushing and syncing a read-only
  handle are harmless. Windows may request write-capable access while
  opening a directory for enumeration. A non-destructive write-capable
  open can require a bounded source lookup to distinguish a directory from
  a file. File writes remain forbidden. Supersede, overwrite and
  delete-on-close requests are rejected before any source lookup.
- An ordinary rename of a tracked ancestor carries the attachment with it.
  A case-only rename of that same ancestor follows ordinary volume rules.
  Removing that ancestor or moving it to Trash, Scratch or a discard directory
  fails. A recursive delete can still remove unprotected siblings before it
  fails. Ignore rules cannot turn the attachment into scratch storage.
- A scan must finish within 256 provider pages and 8,192 children including
  omissions. A decoded S3 key including its prefix may use at most 1,024
  bytes. Each scan allows 2 MiB of child names including invalid names and
  directory slashes, plus 2 MiB of continuation tokens with at most 64 KiB
  per token. The complete next request URI, including the encoded prefix
  and token, must also fit in 65,534 bytes. A larger root fails connect
  with `source_too_large`. An oversized
  mounted listing fails with `EFBIG` or `STATUS_FILE_TOO_LARGE` and returns
  no partial inventory. Each attachment holds up to 64 cached listings and
  64 cached file stats, with at most 65,536 stable inodes and 1,024 bytes
  per relative path.
- The first listing of a directory waits up to six seconds for the source. A
  mount runs four such waits at once and returns "try again" for more.
- Attached file ranges use a separate local cache of 5% of the cache size,
  at least 64 MiB and at most 1 GiB.
- A file or directory created at the same path at the same moment can still
  collide with an attachment. Nothing is overwritten and status shows
  `conflict`.
