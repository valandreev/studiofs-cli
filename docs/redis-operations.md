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

## Connect a server

A step-by-step Docker deployment for end users is in
[user guide chapter 33](user-guide/en/33-valkey-a-metadata-server-without-postgresql.md).
This section lists the rules it follows.

### Connection URL

```text
redis://[user[:password]@]host[:port][/db]
rediss://[user[:password]@]host[:port][/db][?tls_ca_file=<path>]
```

- Only standalone `redis://` and `rediss://` endpoints are accepted. The
  default port is 6379, the default database 0.
- `rediss://` validates the server certificate against the bundled WebPKI
  roots plus the PEM bundle named by `tls_ca_file`. `tls_ca_file` is the only
  query parameter and is accepted only on `rediss://`. `STUDIOFS_TLS_CA_FILE`
  does not apply to Redis endpoints.
- Percent-encode reserved characters in the user name and password, and
  spaces in the CA path.
- StudioFS does not refuse a plain `redis://` URL to a remote host. The link
  carries the volume's metadata and key material, so use `rediss://` for
  anything that leaves the host, even inside a private network.
- `init` stores the URL in the volume format with the default key prefix
  `sfs:v1`. `discover` and `load` use the same prefix.

### TLS

Run the server with TLS only (`port 0`, `tls-port 6380`) and a server
certificate whose `subjectAltName` matches the host name or address in the
URL. Client certificates are not used: set `tls-auth-clients no` and rely on
the ACL password.

The official image runs `valkey-server` as UID 999 (`valkey`). Make the server
key and the ACL file readable by that user only (`chown 999:999`,
`chmod 600`); the certificates can stay world-readable. With root ownership and
mode 600, Valkey refuses to start (`Error loading ACLs ... Permission denied`).

### ACL user

Disable the `default` user and give StudioFS clients a dedicated user. This
grant was tested with `init`, `compatibility`, two mounts, publication,
Pub/Sub, snapshots, `trash-days`, a Janitor dry run, `dump`, full `destroy`
and `load` on Valkey 9.2.1 (2026-12-09, SFS-1053):

```text
user default off
user admin on >ADMIN-PASSWORD ~* &* +@all
user studiofs on >CLIENT-PASSWORD resetkeys ~sfs:v1:* ~studiofs:durability-anchor resetchannels &sfs:v1:* -@all +@read +@write +@scripting +@pubsub +@connection +@fast -@dangerous +info +config|get +waitaof +time -function|flush -function|delete -function|restore -script|flush
```

- `~sfs:v1:*` covers every volume key and the global registry;
  `~studiofs:durability-anchor` is the key the connection writes before each
  `WAITAOF` durability proof; `&sfs:v1:*` covers the change-notification
  channels.
- Key patterns do not limit commands that act on a whole database. `@write`
  includes `FLUSHALL`, `FLUSHDB` and `SWAPDB`, and the other granted
  categories include `KEYS`, `MIGRATE`, `RESTORE`, `SORT` and `CLIENT KILL`.
  `-@dangerous` removes all of them, following the
  [Valkey ACL documentation](https://valkey.io/topics/acl/). `-script|flush` and the `-function|...` rules remove the
  remaining cache and library wipes.
- `+info` and `+config|get` come after `-@dangerous`, which also removes them.
  `+info` is required: without it admission cannot identify the server and
  refuses (`grant INFO to the ACL user`). `+config|get` lets admission read
  `appendfsync` and `maxmemory-policy` directly. `CONFIG SET` stays denied.
- `+@scripting` lets the first client install the `studiofs_meta_v1` function
  library with `FUNCTION LOAD`.
- The client must still write and delete `sfs:v1:*` keys. The password is
  therefore write access to every StudioFS volume on the server; keep it as
  secret as the S3 keys.
- Check the grant without running anything: as the admin user,
  `ACL DRYRUN studiofs FLUSHALL` (and `FLUSHDB`, `SWAPDB 0 1`, `KEYS *`) must
  answer `User studiofs has no permissions to run ...`. On 2026-12-09 these
  were denied, and the functional run above passed under this grant.
- The function library is global to the server, so every user that may load
  functions can replace it. Key patterns separate keys, not the library: give
  parties that must not affect each other separate servers.

### Firewall

Publish the port only on a private address (Tailscale, NetBird, a VPC) and
block it elsewhere. Docker's published ports can bypass host firewalls such as
`ufw`, so bind the port to the private address in the Compose file instead of
`0.0.0.0`.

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

### Disk

The data directory holds the AOF (base, incremental and manifest files). An
AOF rewrite writes the new base next to the old files, so the directory
briefly needs about twice its usual size: in the pilot it peaked at 248 MiB
with a 169 MiB AOF. Keep free space of at least three times the current data
directory, which covers a rewrite plus one backup copy on the same disk, and
alert well before it runs out. Use SSD storage: with `appendfsync always`,
every publication waits for an fsync.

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

## Move a volume between backends

A volume's metadata backend is fixed when it is created. The only supported way
to move a volume between PostgreSQL and a Redis-compatible server, in either
direction, is the offline `dump`/`load` procedure in
[configuration.md](configuration.md#load). It keeps the S3 payloads in place
and the volume name, UUID, data prefix and encryption.

- Close the old server to every client, Janitor and admin command before
  `load`, and keep it closed: both volumes reference the same S3 objects.
- A dump never carries Snapshot v2 state. `dump` refuses a volume with
  snapshots unless `--allow-snapshots` is given; then keep the destination
  Janitor stopped while the old server's snapshots still pin S3 objects.
- `load` into Redis refuses a server that already holds the dumped name, UUID
  or any Snapshot v2 state. Load into an empty server.
- Every client then runs `studiofs destroy <name> --local` and
  `studiofs discover <name> --meta <new URL>`. Never retire the old volume with
  a full `destroy`: it deletes the shared payloads.
- A PostgreSQL volume written by 0.2.5 or 0.2.6 moves to Redis with a dump
  made by that release (dump version 5) and a 0.2.7 `load`.

Releases before 0.2.7 reject `redis://` and `rediss://` URLs, so every client
of a Redis-backed volume must run 0.2.7 or later. PostgreSQL volumes keep the
0.2.5 support window.

## Troubleshooting and support

| Symptom | Cause | Action |
| --- | --- | --- |
| `Admission: refused; appendfsync is everysec` | Acknowledged writes can be lost on a crash | `appendfsync always` |
| `Admission: refused; maxmemory-policy is <policy>` | Eviction can delete metadata | `maxmemory-policy noeviction` |
| `Admission: refused; cannot identify server: grant INFO to the ACL user` | ACL denies `INFO` | Add `+info` and `+config\|get` |
| `Admission: read-only; ...` | `maxmemory-policy` cannot be read | Grant `+config\|get` or `INFO memory` |
| `durability anchor write failed: grant the pool user write access to the anchor key` | ACL denies `studiofs:durability-anchor` | Add `~studiofs:durability-anchor` |
| `shared redis_layout_install lease lost: another redis layout installation or upgrade is already in progress` | Another client is installing the layout, or an interrupted attempt still holds the lease (about one minute) | Wait for the lease to expire and rerun the command |
| `RepairRequired` for the function library | The server holds a `studiofs_meta_v1` library from a different build, typically a pre-release stand | Use a fresh server for release builds; do not flush a shared server |
| `OOM command not allowed when used memory > 'maxmemory'` in logs; publications fail | `noeviction` limit reached | Raise `maxmemory` with container headroom, or move to a larger host; nothing was evicted |
| Container exits with code 137 | Kernel OOM killer: too little headroom above `maxmemory` | Raise the container limit or lower `maxmemory` |
| Server unreachable | Network, TLS or server down | Mounts keep serving local metadata and publish once the server returns. Check `studiofs compatibility` for the category |
| `unsupported metadata URL scheme` | Client older than 0.2.7 | Upgrade the client |

For a support request, collect, with secrets removed:

1. `studiofs --version` and `studiofs compatibility <name>` from an affected
   computer with the volume unmounted. The report never prints the URL,
   password or DSN.
2. `studiofs status <name>`, and the mount log from the client root.
3. From the server, as the admin user: `INFO server`, `INFO persistence`,
   `INFO memory`, `CONFIG GET appendfsync`, `CONFIG GET maxmemory*`, the
   container memory limit and `docker inspect --format '{{.State.OOMKilled}}'`.
4. Free space on the data directory's disk.

Do not send dumps, `users.acl`, AOF/RDB files or the URL: they carry
credentials or volume keys.
