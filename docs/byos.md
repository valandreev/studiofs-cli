# External attachments (BYOS)

**BYOS is unreleased.** Shipping builds refuse activation on both PostgreSQL
and Valkey. On a live mount, the feature check refuses `byos-connect` and
`byos-disconnect` with `feature_unavailable` before reading attachment
credentials. See [ADR 0024](adr/0024-byos-attachment-contract.md) for the
remaining release requirements.

The planned feature would show an S3-compatible bucket or prefix as a shared
read-only directory. StudioFS would read objects on demand and leave the
originals at the source. External writes, offline access or connection,
Dropbox and Google Drive are outside the scope of BYOS v1.

Under the [planned compatibility policy](roadmap.md), only a volume explicitly
enabled for BYOS would require BYOS-capable StudioFS 0.3.6 or later on every
client. Ordinary volumes keep the [rolling compatibility window](persisted-format-compatibility.md).

The following command, status and limit descriptions cover the unreleased
design. Provider and platform support remain unverified.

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

### When the source changes

An open descriptor follows the same key within its original attachment.
A read uses one object size, strong ETag and optional version ID. A cold
range carries `If-Match` and must return a matching partial response. A
full-body response to that request fails even if the length looks right.

On a failed condition (HTTP 412) or a changed response validator, StudioFS
discards the entire staged read. It checks the path and requests fresh
metadata with HEAD. It retries the original offset and count against the
new size, including a short read or zero bytes at EOF. It never sends an
unconditional payload GET. Old chunks have separate cache keys and age
out under the same size and entry limits.

A completely warm read, including a read beyond the previous EOF, may
see the old version until the successful stat expires. Hits do not extend
its five-second lifetime. The next read rechecks the source. There is no
background polling of idle files. Linux can also cache the size shown by
`fstat` for one second after the mount learns of a change.

The unit of consistency is **one VFS read**. Linux may split one large
`read(2)` into several FUSE requests. A replacement between them can
leave an old prefix and a new suffix in the application buffer. Completed
requests and earlier reads cannot be recalled. Applications needing a
snapshot should use an immutable source key.

Two restarts share one five-second deadline with the first attempt.
A lagging HEAD that repeats a rejected validator consumes a restart
without reading those bytes. After a rejection, even a later call needs
a successful conditional GET before it can use warm chunks again. A
refresh on the same connection uses the same budget. If the mount
suspends, reconnects or detaches the binding during a read, that attempt
fails. Reattaching at the same path never redirects the old descriptor.

| Read failure | POSIX | WinFSP mapping |
| --- | --- | --- |
| Missing object (404) | `ENOENT` | `STATUS_OBJECT_NAME_NOT_FOUND` |
| Provider denial (401 or 403) | `EACCES` | `STATUS_ACCESS_DENIED` |
| Transport failure | `EHOSTUNREACH` | `STATUS_BAD_NETWORK_PATH` |
| Read deadline | `ETIMEDOUT` | `STATUS_IO_TIMEOUT` |
| Repeated changes | `EIO` | `STATUS_UNSUCCESSFUL` |
| Invalid range response (such as 200) | `EIO` | `STATUS_DATA_ERROR` |

A missing object, denied request or transport failure reports
`health=unavailable` in `studiofs status`. Only denial marks the keys
`credentials=rejected`. A later successful provider operation updates
that report. After a 404 the descriptor can read a re-upload when the
same unambiguous path is visible again. A cached directory listing can
delay rediscovery for up to five seconds.

### Platform caching and copies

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
