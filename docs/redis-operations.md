# Operating a Redis-compatible metadata server

This page is for the person who deploys the Redis OSS or Valkey server that
holds shared metadata for Redis-backed volumes. StudioFS is certified on
Valkey 9.2.1. Redis OSS (8.0.3 or later) speaks the same protocol and is
admitted too, but it is not tested separately. The evidence behind each rule is in
[redis-compatible-backend-feasibility.md](./architecture/redis-compatible-backend-feasibility.md#5-supported-configurations-and-what-can-be-promised).

## Supported servers

| Server and mode | Status |
| --- | --- |
| Valkey 9.2.1, standalone | **Supported.** Every Redis test gate runs on it. |
| Valkey 8.1.3 or later other than 9.2.1, standalone | Compatible, not tested. Admitted by the same checks. |
| Redis OSS 8.0.3 or later, standalone | Compatible, not tested. Admitted by the same checks. |
| Redis Cloud and other managed services, Flex included | Not certified. See [Managed services](#managed-services). |
| Sentinel or Cluster | Refused. |
| Other HA that promotes a replica behind a plain endpoint (proxy, virtual IP, DNS failover) | Not supported. Admission cannot always detect it. |
| Kvrocks, Garnet, EloqKV, EloqData Lavik, or any server that does not identify as Redis OSS or Valkey | Refused. |

**Supported** means that these tests run against
`valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70`:
the live contract tests (`redis_event_log_live.rs`), the mounted E2E backend
matrix, the metadata-server SIGKILL chaos scenario, and the
`tools/redis-compat` harness. Together they cover durable publication, script
atomicity, fencing, `TIME` and TTL leases, Pub/Sub, restricted ACLs and the
memory limit. **Compatible** means admission accepts the server, but the
0.2.7 tests never run against it.

The only failover tested is a restart of the same standalone server from its
AOF. Promoting a replica can lose acknowledged writes, because `WAITAOF`
confirms only the local fsync, not replication. Admission refuses Sentinel and
Cluster endpoints, and any server that reports `cluster` or `sentinel` mode.
It cannot see failover that happens outside the server. A proxy, virtual IP or
DNS name that switches to a promoted replica still looks like a standalone
server, so admission accepts it. Do not put such a setup in front of
StudioFS: a passing admission check does not make it safe.

Each server, supported or compatible, must also meet the configuration rules
below. Admission checks them on every new connection:

| Setting | Read-write mount |
| --- | --- |
| `appendonly no` | Refused |
| `appendfsync everysec` or `no` | Refused |
| `no-appendfsync-on-rewrite yes` | Refused |
| `maxmemory-policy` other than `noeviction` | Refused |
| `maxmemory-policy` unreadable (ACL hides `INFO memory` and `CONFIG`) | Read-only |
| Server type, version or mode unreadable | Refused |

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

### Sizing a self-hosted server

A self-hosted Valkey keeps the whole metadata dataset in RAM, so RAM caps the
volume size. These are example starting points, not a certified minimum or
limit. The [SFS-1051 pilot](./perf/sfs-1051-valkey-vps-sizing.md) did not run
either one to its ceiling, or on a host with that much RAM.

| Host RAM (example) | Valkey container or cgroup limit | OS, Docker and other processes | `maxmemory` |
| --- | --- | --- | --- |
| 1 GiB | 512–700 MiB | 300–512 MiB | Below the cgroup limit, with the headroom above. The pilot used `450mb` in a 700 MiB cgroup. |
| 2 GiB | about 1.5 GiB | about 512 MiB | Below the cgroup limit, with the headroom above. |

The harness's 2 GiB tests (`maxmemory 1500mb` in a 2 GiB cgroup) ran on a
larger host. They show how
the container behaves at that limit. They are not advice to give a whole
2 GiB VPS to Valkey.

The pilot measured about 2.8 KiB of `used_memory` per file, with 3.9 payload
objects per file. Your mix will differ. Watch `Memory` in
`studiofs compatibility` as the volume grows, and move to a larger host before
`used` approaches `max`.

## Managed services

Redis Cloud, Redis Cloud Flex and other managed services are not certified.
Admission treats them like any other server: it admits what it can prove and
refuses what it cannot.

- **Visibility.** Managed plans often hide `CONFIG` and parts of `INFO`. If
  `maxmemory-policy` cannot be read, mounts stay read-only. If the service
  rejects `WAITAOF`, or reports that no local fsync happened, every
  publication fails.
- **AOF `everysec`.** Many managed plans default to AOF `everysec`. StudioFS
  does not treat it as a zero-loss acknowledgement. Admission refuses
  `everysec` when it can read the setting. When it cannot, the deployment is
  outside what StudioFS has tested.
- **RAM.** The self-hosted sizing above does not apply. Flex keeps part of the
  dataset on flash, so the in-RAM figures from the pilot and the memory-limit
  tests do not carry over. Size a managed plan from the provider's dataset
  limit, and check `Memory` in `studiofs compatibility` against it.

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
