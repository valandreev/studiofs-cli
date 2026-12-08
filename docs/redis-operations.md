# Operating a Redis-compatible metadata server

This page is for the person who deploys the Redis OSS or Valkey server that
holds shared metadata for Redis-backed volumes. StudioFS is tested on Valkey
9.2.1. Redis OSS (8.0.3 or later) speaks the same protocol and is admitted
too, but it is not tested separately. The evidence behind each rule is in
[redis-compatible-backend-feasibility.md](./architecture/redis-compatible-backend-feasibility.md#5-supported-configurations-and-what-can-be-promised).

## Check a server

Run `studiofs compatibility <name>` on a computer where the volume has a
stopped local cache. For a Redis-backed volume it first prints a `Redis server`
section:

```text
Redis server
  Server:           Valkey 9.2.1
  AOF:              enabled, appendfsync always
  maxmemory-policy: noeviction
  Memory:           3.0MiB used / 512.0MiB max
  Admission:        read-write
```

`Admission` is the same verdict a mount reaches when it connects:
`read-write`, `read-only; <reason>` or `refused; <reason>`. Each reason names
the setting to change. When the server cannot be probed, `Status` gives the
category (unreachable, authentication refused, invalid endpoint) instead of the
server's error text. The report never prints the endpoint, password or DSN.

`studiofs status` never contacts the Redis server. Its
`Metadata backend` line shows which backend a mounted process serves.

## Required persistence

- `appendonly yes` and `appendfsync always`. `everysec` is refused: it lost
  acknowledged writes to a process kill.
- `no-appendfsync-on-rewrite no` (the default).
- Mounts also prove every publication with `WAITAOF` on the same connection.
  That catches `appendonly no` and the `no-appendfsync-on-rewrite yes` gap at
  the next publication. It does not catch a switch to `appendfsync everysec`,
  because `WAITAOF` confirms under `everysec` too. That switch and a
  `maxmemory-policy` change are caught when the mount re-proves admission, on
  each new server connection and before it resolves an unknown publication
  outcome. While that proof fails, the mount refuses metadata writes.
- Kvrocks is not supported and is refused at admission. Its WAL setting
  `rocksdb.write_options.sync yes` does fsync each write, but it does not fix
  the missing script atomicity or `WAITAOF`.

## Memory and eviction

- `maxmemory-policy noeviction` (the default). Any evicting policy can delete
  metadata silently, so mounts refuse read-write under it. Treat the policy as
  fixed configuration: a change between two checks is a risk the client cannot
  close.
- Set `maxmemory` for the full metadata dataset plus chunked checkpoints. Under
  `noeviction` an overflow becomes a refused write (`OOM`), not data loss.
- Keep headroom between `maxmemory` and the container or cgroup limit of at
  least the largest publication plus one checkpoint chunk. Without it the
  kernel OOM killer ends the server instead.

Memory limits are set on the server by the deployer. StudioFS has no
client-side memory setting for the Redis server; it only reports what the
server says.

### Sizing a 1 GiB VPS

A starting point, not a guaranteed benchmark:

- Redis/Valkey container or cgroup limit: 512–700 MiB.
- Reserve 300–512 MiB for the OS, Docker and other processes.
- `maxmemory` below the cgroup limit with the headroom above. The evidence run
  used `maxmemory 450mb noeviction` in a 700 MiB cgroup.

Watch `Memory` in `studiofs compatibility` as the volume grows, and move to a
larger host before `used` approaches `max`.

## Backup and restore

A backup is a Redis snapshot plus every S3 object that snapshot references.
Back up one or the other format below; restore uses the matching procedure.

The AOF and RDB files hold the whole Redis instance, not one volume. When one
server serves several volumes, a backup covers all of them and a restore rolls
all of them back to the snapshot. Every step below therefore applies to every
volume on that server. If you need to restore volumes independently, give
each volume its own Redis server.

### Protect the S3 objects

The snapshot references objects that StudioFS deletes later. Three things send
S3 deletes: the janitor inside every mounted client, `studiofs janitor`, and
`studiofs destroy`.

- With object retention, or bucket versioning whose lifecycle rules keep
  noncurrent versions, for at least as long as the backup is kept, deleted
  objects can be recovered, and nothing has to stop. Versioning with a shorter
  noncurrent-version expiry does not count.
- Without it, stop every deleter before you take the Redis snapshot, and keep
  it stopped until the S3 copy is complete, for every volume on the server: unmount those
  volumes on every client, and do not run `studiofs janitor` or
  `studiofs destroy` for any of them. Stopping only the CLI janitor is not
  enough, because mounted clients delete too.

### Back up the AOF

`appendonly yes` is required, so the AOF is the primary copy.

1. Record `CONFIG GET auto-aof-rewrite-percentage`, then run
   `CONFIG SET auto-aof-rewrite-percentage 0` to stop automatic rewrites.
2. Do not run `BGREWRITEAOF` until step 5.
3. Wait until `INFO persistence` shows `aof_rewrite_in_progress:0`.
4. Copy the whole AOF directory (`appenddirname`, base, incremental and
   manifest files together).
5. Restore the recorded `auto-aof-rewrite-percentage`.

A rewrite that starts during the copy replaces files in the directory, so the
copy can mix two generations; that is why rewrites stay off until the copy
ends.

### Back up an RDB snapshot

1. Run `BGSAVE` and check that it replies `Background saving started`; if a
   save is already running, wait for it to finish and run `BGSAVE` again.
   Then wait until `INFO persistence` shows `rdb_bgsave_in_progress:0` and
   `rdb_last_bgsave_status:ok`. Do not rely on `LASTSAVE` changing: it has
   one-second resolution.
2. Copy the `dump.rdb` file (`dir` and `dbfilename`).

### Restore

1. Unmount every volume on the server on every client, and run no
   `studiofs janitor` or `studiofs destroy` for any of them. A restore also
   discards metadata those volumes wrote after the snapshot.
2. Stop the server. With `appendonly yes`, Redis rebuilds the dataset from the
   AOF at startup and ignores `dump.rdb`, so a replaced `dump.rdb` alone is
   not restored.
   - **AOF backup:** replace the whole `appenddirname` directory with the
     backup, then start the server with its normal configuration.
   - **RDB backup:** move the current `appenddirname` directory aside, put
     `dump.rdb` in place, and start the server once with `appendonly no` so it
     loads the RDB. Run `CONFIG SET appendonly yes` and wait until
     `INFO persistence` shows `aof_rewrite_in_progress:0` and
     `aof_last_bgrewrite_status:ok`. Then persist the setting
     (`CONFIG REWRITE` or the config file). Do not restart with
     `appendonly yes` before that AOF exists, or Redis starts from an empty
     or old AOF.
3. Restore the S3 objects the snapshot references, for every volume on the
   server, if any were deleted.
4. Before a client mounts any of these volumes again, run
   `studiofs compatibility <name>` there. The
   report must show `Admission: read-write`. It also prints the local version
   and the shared head. A local version ahead of the restored head means that
   cache saw changes the restore removed; do not mount it or clear it, and ask
   for support.

### Verify a backup

Test a backup before you need it, in an isolated environment that cannot reach
the production Redis server or bucket. The restored metadata still names the
production S3 endpoint and bucket, and a client connected to it could publish
into, or delete from, the live volume.

1. Restore the Redis backup on a test server, and copy the matching S3 objects
   into a test S3 service that answers for the same endpoint and bucket inside
   the isolated network.
2. Connect a client with its own client root to the test server, and run
   `studiofs compatibility <name>`; it must show `Admission: read-write`.
3. Mount with `--read-only` and read a sample of files to confirm that their
   payloads exist.
