# Operating a Redis-compatible metadata server

This page is for the person who deploys the Redis OSS or Valkey server that
holds shared metadata for Redis-backed volumes. The evidence behind each rule
is in
[redis-compatible-backend-feasibility.md](./architecture/redis-compatible-backend-feasibility.md#5-supported-configurations-and-what-can-be-promised).

## Check a server

Run `studiofs compatibility <name>` on a computer where the volume has a
stopped local cache. For a Redis-backed volume it first prints a `Redis server`
section:

```text
Redis server
  Server:           Valkey 8.1.3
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

`studiofs status` stays local-only and never contacts the server. Its
`Metadata backend` line shows which backend a mounted process serves.

## Required persistence

- `appendonly yes` and `appendfsync always`. `everysec` is refused: it lost
  acknowledged writes to a process kill.
- `no-appendfsync-on-rewrite no` (the default).
- Mounts also prove every publication with `WAITAOF` on the same connection,
  so a setting changed at runtime is caught at the next publication.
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

A backup is a Redis snapshot plus the S3 objects that snapshot references.

1. Take the Redis snapshot: `BGREWRITEAOF` and copy the AOF directory after the
   rewrite completes, or `BGSAVE` and copy the RDB file.
2. Keep the S3 side consistent with it. The snapshot can reference objects that
   payload GC or the Janitor delete later, so keep deleted objects at least as
   long as the backup (for example with bucket versioning or retention), or do
   not run destructive Janitor work between the snapshot and its S3 backup.

To restore:

1. Unmount the volume on every client.
2. Stop the server, replace its data directory with the backup, and start it.
   Restore the S3 objects the snapshot references if any were deleted.
3. Before a client mounts again, run `studiofs compatibility <name>` there. It
   prints the local version and the shared head. A local version ahead of the
   restored head means that cache saw changes the restore removed; do not
   mount it or clear it, and ask for support.
