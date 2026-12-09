# 33. Valkey: A Metadata Server Without PostgreSQL

From 0.2.7, a volume can keep its shared metadata in **Valkey** instead of PostgreSQL. Valkey is a small in-memory server that speaks the Redis protocol. Files still live in S3, and each computer still works from its local cache. Only the shared "brain" from [chapter 07](07-postgresql-the-brain-behind-the-files.md) changes.

PostgreSQL stays the default, and every PostgreSQL chapter still applies. Read this chapter only if you want to run StudioFS without PostgreSQL.

## PostgreSQL or Valkey?

| | PostgreSQL | Valkey |
|---|---|---|
| Status | Default, supported since 0.2.0 | Supported from 0.2.7, on Valkey 9.2.1 |
| Where the data lives | On disk | In RAM, with every write also saved to disk |
| What limits volume size | Disk | The server's RAM |
| Small VPS | Works | Lighter to run, but RAM caps how many files the volume can hold |
| Clients older than 0.2.7 | Can share the volume (0.2.5 and later) | Cannot connect |

Choose Valkey if you do not want to run PostgreSQL and the volume fits in the server's RAM. As a rough guide, about 2.8 KiB of Valkey memory per file was measured in our test mix (see [Memory and disk](#memory-and-disk)). Choose PostgreSQL if the volume will be very large, or if computers that still run 0.2.5 or 0.2.6 must keep working with it.

**The backend is fixed for each volume.** `studiofs init` records it, and every computer follows it. You cannot switch a volume by editing settings. The only supported way to move a volume between PostgreSQL and Valkey is the offline migration in [Moving a volume between PostgreSQL and Valkey](#moving-a-volume-between-postgresql-and-valkey).

## Which servers are supported

| Server | Status |
|---|---|
| Valkey 9.2.1, single server | **Supported.** Every StudioFS test for this backend runs on it. |
| Other Valkey 8.1.3 or later, or Redis OSS 8.0.3 or later, single server | Compatible: StudioFS lets you connect, but the 0.2.7 tests do not run on it. |
| Redis Cloud, Redis Cloud Flex and other managed services | Not certified. |
| Sentinel, Cluster, or a failover proxy in front of replicas | Not supported. |
| Garnet, Kvrocks, Pika, EloqKV and other Redis-like servers | Refused. |

The full rules are in [Operating a Redis-compatible metadata server](../../redis-operations.md#supported-servers).

## What you need

- A Linux server with Docker Engine and Docker Compose, reachable from your computers through a private network such as [Tailscale or NetBird](08-tailscale-netbird-a-private-path-to-postgresql.md).
- An SSD with free space for the Valkey files (see [Memory and disk](#memory-and-disk)).
- Enough RAM. These are starting points, not certified minimums:

| Server RAM | Valkey container limit | Left for the system and Docker | `maxmemory` |
|---|---|---|---|
| 1 GiB | 512–700 MiB | 300–512 MiB | `450mb` in a 700 MiB container (the tested setup); proportionally less at 512 MiB |
| 2 GiB | about 1.5 GiB | about 512 MiB | below the limit with the same headroom, for example `1200mb` in a 1536 MiB container (not tested at full size) |

Never give the whole server's RAM to Valkey. The system and Docker need their share, and Valkey needs headroom above `maxmemory` while it rewrites its files.

- S3 storage, prepared as in [chapter 06](06-s3-a-home-for-your-files.md).

## Step 1. Prepare a directory and TLS certificates

Valkey carries your metadata and volume keys over the network, so use TLS. On the server:

```bash
mkdir -p ~/studiofs-valkey/{tls,data}
cd ~/studiofs-valkey/tls

# Your own small certificate authority (CA).
openssl req -x509 -new -nodes -newkey rsa:2048 -days 3650 \
  -keyout ca.key -out ca.crt -subj "/CN=studiofs-valkey-ca"

# The server certificate. Put the name or address your computers will use in subjectAltName.
openssl req -new -nodes -newkey rsa:2048 \
  -keyout valkey.key -out valkey.csr -subj "/CN=valkey.example.internal"
printf "subjectAltName=DNS:valkey.example.internal,IP:100.64.0.10\nextendedKeyUsage=serverAuth\n" > ext.cnf
openssl x509 -req -in valkey.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -days 825 -extfile ext.cnf -out valkey.crt

chmod 600 ca.key
chmod 644 ca.crt valkey.crt
sudo chown 999:999 valkey.key
sudo chmod 600 valkey.key
```

Replace `valkey.example.internal` and `100.64.0.10` with your server's private name and address. The server key `valkey.key` is a secret: UID 999 is the `valkey` user inside the official image, so after these commands only Valkey and root can read it. Keep `ca.key` off the network. Every StudioFS computer will need a copy of `ca.crt`, and nothing else from this directory.

## Step 2. Write the Valkey configuration

Create `~/studiofs-valkey/valkey.conf`:

```text
# TLS only: the plain port is closed.
port 0
tls-port 6380
tls-cert-file /tls/valkey.crt
tls-key-file /tls/valkey.key
tls-ca-cert-file /tls/ca.crt
tls-auth-clients no

# Users come from the ACL file.
aclfile /usr/local/etc/valkey/users.acl

# Every acknowledged write is saved to disk first. StudioFS refuses other settings.
appendonly yes
appendfsync always
no-appendfsync-on-rewrite no
auto-aof-rewrite-percentage 100
auto-aof-rewrite-min-size 64mb
dir /data

# At the memory limit, refuse writes instead of deleting metadata.
maxmemory 450mb
maxmemory-policy noeviction
```

For the 2 GiB profile, raise `maxmemory` with the container limit (for example `1200mb` with `1536m`). Do not change `appendfsync` or `maxmemory-policy`: StudioFS refuses to write to a server with `appendfsync everysec` or with any eviction policy.

## Step 3. Create the users

Create `~/studiofs-valkey/users.acl` with two users: `admin` for you, and `studiofs` for the StudioFS computers.

```text
user default off
user admin on >ADMIN-PASSWORD ~* &* +@all
user studiofs on >CLIENT-PASSWORD resetkeys ~sfs:v1:* ~studiofs:durability-anchor resetchannels &sfs:v1:* -@all +@read +@write +@scripting +@pubsub +@connection +@fast -@dangerous +info +config|get +waitaof +time -function|flush -function|delete -function|restore -script|flush
```

Replace both passwords with long random strings, for example from `openssl rand -hex 24`. The `studiofs` user:

- can touch only StudioFS keys and notification channels;
- cannot run server-wide or administrative commands: `-@dangerous` removes `FLUSHALL`, `FLUSHDB`, `SWAPDB`, `KEYS`, `MIGRATE`, `RESTORE`, `CLIENT KILL`, `CONFIG SET` and the rest of that category, and the last rules remove `FUNCTION FLUSH`, `DELETE`, `RESTORE` and `SCRIPT FLUSH`;
- can read the settings StudioFS must check (`INFO` and `CONFIG GET`), which are added back after `-@dangerous`. Without `INFO`, StudioFS refuses to connect, because it cannot verify the server.

The `studiofs` user still has to change and delete StudioFS keys for normal work. Anyone with its password can damage every volume on this server, so keep the password as secret as the S3 keys.

Valkey reads this file as UID 999, and it holds passwords. Protect it:

```bash
sudo chown 999:999 ~/studiofs-valkey/users.acl
sudo chmod 600 ~/studiofs-valkey/users.acl
```

Edit it later with `sudo`.

## Step 4. Start Valkey

Create `~/studiofs-valkey/compose.yaml`:

```yaml
services:
  valkey:
    image: valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70
    container_name: studiofs-valkey
    restart: unless-stopped
    command: ["valkey-server", "/usr/local/etc/valkey/valkey.conf"]
    mem_limit: 700m
    memswap_limit: 700m
    ports:
      - "100.64.0.10:6380:6380"
    volumes:
      - ./valkey.conf:/usr/local/etc/valkey/valkey.conf:ro
      - ./users.acl:/usr/local/etc/valkey/users.acl:ro
      - ./tls:/tls:ro
      - ./data:/data
```

- The image is pinned by digest, so you get exactly the Valkey that StudioFS is tested on.
- `mem_limit` is the container limit from the table. For the 2 GiB profile use `1536m` for both values.
- `memswap_limit` equal to `mem_limit` turns off swap for Valkey.
- The port is published only on the private address, never on `0.0.0.0`.

Start it and check the log:

```bash
cd ~/studiofs-valkey
docker compose up -d
docker compose logs valkey | tail -3
```

The last line should end with `Ready to accept connections tls`.

Check that the `studiofs` user cannot wipe the server. `ACL DRYRUN` only checks the permission; it does not run the command. Type the admin password when asked:

```bash
docker exec -it studiofs-valkey valkey-cli --tls -p 6380 --cacert /tls/ca.crt \
  --user admin --askpass ACL DRYRUN studiofs FLUSHALL
```

The answer must be `User studiofs has no permissions to run the 'flushall' command`. Repeat with `FLUSHDB`.

## Step 5. Close the firewall

Allow port 6380 only from your private network. With `ufw` and Tailscale, for example:

```bash
sudo ufw allow in on tailscale0 to any port 6380 proto tcp
sudo ufw deny 6380/tcp
```

Docker can bypass `ufw` for published ports, which is why Step 4 binds the port to the private address. Check from a computer outside the private network that port 6380 is closed.

## Step 6. Create the volume on the first computer

Copy `ca.crt` to the first computer, for example to `~/.studiofs/valkey-ca.crt`. The connection URL has this form:

```text
rediss://studiofs:<CLIENT-PASSWORD>@<server>:6380/0?tls_ca_file=<path to ca.crt>
```

`rediss://` (with two `s`) means TLS. Percent-encode special characters in the password and spaces in the path (a space is `%20`). On Windows, write the path with forward slashes, for example `C:/Users/me/valkey-ca.crt`.

Create the volume:

```bash
studiofs init projectfs \
  --endpoint https://s3.example.com --bucket studio-files \
  --access-key <S3-ACCESS-KEY> --secret-key <S3-SECRET-KEY> \
  --meta "rediss://studiofs:<CLIENT-PASSWORD>@valkey.example.internal:6380/0?tls_ca_file=/home/me/.studiofs/valkey-ca.crt"
```

The result names the backend:

```text
✓ Volume 'projectfs' initialized
  ...
  Metadata backend: Redis
  Volume ID: 1
```

Before you mount, check the server:

```bash
studiofs compatibility projectfs
```

The first part of the report must look like this:

```text
Redis server
  Server:           Valkey 9.2.1
  AOF:              enabled, appendfsync always
  maxmemory-policy: noeviction
  Memory:           2.2MiB used / 450.0MiB max
  Admission:        read-write
```

Then mount the volume as in [chapter 14](14-mount-your-volume-studiofs-mount.md).

## Step 7. Connect a second computer

On the second computer, install StudioFS 0.2.7 or later, copy the same `ca.crt`, and run `discover` with the same URL (adjust the CA path for this computer):

```bash
studiofs discover projectfs \
  --meta "rediss://studiofs:<CLIENT-PASSWORD>@valkey.example.internal:6380/0?tls_ca_file=/home/me/.studiofs/valkey-ca.crt"
studiofs mount projectfs /mnt/studio/projectfs
```

Files from the first computer appear once that computer has uploaded and published them, as in [chapter 16](16-connect-a-second-computer-studiofs-discover.md). Valkey notifies the other computers about each published change, and they also check for changes on their own, so a missed notification only delays a change.

## Everyday commands

The commands from the other chapters work the same way on a Valkey volume:

```bash
studiofs status projectfs                 # local only, never contacts Valkey
studiofs compatibility projectfs          # adds the "Redis server" check
studiofs snapshot projectfs create
studiofs snapshot projectfs list
studiofs trash-days projectfs 7
studiofs quota projectfs
studiofs janitor projectfs --dry-run      # with the volume unmounted on this computer
```

## Memory and disk

**Memory.** Valkey keeps the whole metadata set in RAM. In our pilot, 48,000 files used about 130 MiB of Valkey memory, about 2.8 KiB per file. Your mix of files will differ. Watch the `Memory` line in `studiofs compatibility`. When `used` approaches `max`, Valkey refuses new metadata writes (`OOM`): the mounts stop publishing changes, but nothing is deleted. Move to a larger server before that point.

**Disk.** Valkey writes every change to its append-only file (AOF) in `data/` and rewrites that file from time to time. During a rewrite the old and new files exist side by side. Keep free SSD space of at least **three times the current size of `data/`**: twice for the rewrite and once for a backup copy. In the pilot, `data/` peaked at 248 MiB while the AOF was 169 MiB. Use an SSD: with `appendfsync always`, every metadata write waits for the disk.

## Backups

A backup is a copy of the Valkey files **plus** every S3 object those files reference. The exact steps, including how to stop file deletion while you copy, are in [Backup and restore](../../redis-operations.md#backup-and-restore). Run them before you rely on the volume, and test a restore once.

## Moving a volume between PostgreSQL and Valkey

`studiofs dump` and `studiofs load` move a volume's metadata in either direction. The files in S3 stay where they are. This is an offline move: plan a maintenance window.

1. **Stop everything.** Unmount the volume on every computer. Stop its Janitor and scheduled jobs. Only you keep access to the old server.
2. **Export.**

   ```bash
   studiofs dump projectfs --path-to-dump ./projectfs-dump.json
   ```

   If the volume has snapshots, `dump` refuses, because snapshots are not moved. Delete them first, or add `--allow-snapshots`. With `--allow-snapshots`, keep the Janitor on the **new** server stopped for as long as the old server's snapshots must stay readable. The new server cannot see them and would delete the S3 objects they need.
3. **Close the old server for good.** Stop it or block it at the firewall, and revoke its passwords. Both servers point at the same S3 files: any write, cleanup or admin command on the old volume can damage the new one.
4. **Import into the new server.** The URL scheme picks the backend:

   ```bash
   studiofs load --path-to-dump ./projectfs-dump.json --meta "rediss://studiofs:<CLIENT-PASSWORD>@valkey.example.internal:6380/0?tls_ca_file=/home/me/.studiofs/valkey-ca.crt"
   # or, to move back:
   studiofs load --path-to-dump ./projectfs-dump.json --meta "postgresql://studiofs:<PASSWORD>@db.example.internal:5432/studiofs"
   ```

   Load into an empty server. A Valkey server that already holds this volume (its name, UUID or snapshots) refuses the load.
5. **Reconnect every computer.**

   ```bash
   studiofs destroy projectfs --local
   studiofs discover projectfs --meta "<new server URL>"
   ```

6. Mount on one computer, open a few files, and only then let everyone back.

**Never** remove the old volume with a full `studiofs destroy`: it deletes the S3 files the new volume uses. `destroy --local` removes only this computer's copy.

**From 0.2.5 or 0.2.6.** A volume on PostgreSQL that 0.2.5 or 0.2.6 wrote can move straight to Valkey. Create the dump with the old release (dump version 5), then install 0.2.7 everywhere and continue from step 3 with the 0.2.7 `load`. The dump keeps the volume name, UUID, S3 location and encryption.

Treat the dump file like a password: it contains the volume's settings and S3 access keys.

## Upgrading, mixing releases and going back

- Computers that run 0.2.5 or 0.2.6 **cannot use a Valkey volume** at all: they reject `redis://` and `rediss://` URLs. Upgrade every computer that uses the volume to 0.2.7 before you create or move a volume to Valkey.
- PostgreSQL volumes are not affected: 0.2.5, 0.2.6 and 0.2.7 computers can keep sharing them, as described in [chapter 32](32-upgrades-and-version-compatibility.md).
- To go back to PostgreSQL, use the migration above in the other direction. There is no in-place downgrade of a Valkey volume to an older release.

## When something goes wrong

| What you see | What it means | What to do |
|---|---|---|
| `Admission: refused; appendfsync is everysec` | Valkey might lose acknowledged changes in a crash | Set `appendfsync always` and restart Valkey |
| `Admission: refused; maxmemory-policy is ...` | Valkey could delete metadata to free memory | Set `maxmemory-policy noeviction` |
| `Admission: refused; cannot identify server: grant INFO to the ACL user` | The ACL user cannot read `INFO` | Add `+info` (and `+config\|get`) to the `studiofs` user |
| `durability anchor write failed: grant the pool user write access to the anchor key` | The ACL user cannot write `studiofs:durability-anchor` | Add `~studiofs:durability-anchor` to the user's keys |
| `... layout installation or upgrade is already in progress` right after a failed `init` | The failed attempt still holds a short lease | Wait a minute and run the same command again |
| `unsupported metadata URL scheme 'rediss'` | This computer runs StudioFS older than 0.2.7 | Upgrade it |
| `tls_ca_file is missing, unreadable, or holds no valid PEM certificate` | Wrong CA path | Check the path in the URL on this computer |
| Mounts stop publishing; Valkey logs `OOM` | Valkey reached `maxmemory` | Give Valkey more memory, or move to a larger server |
| Valkey is down or unreachable | Mounts keep working from local metadata, but other computers no longer see your changes | Bring Valkey back; mounts catch up by themselves |

More detail, including what to collect for a support request, is in [Operating a Redis-compatible metadata server](../../redis-operations.md#troubleshooting-and-support).

---

[Contents](README.md) · [Українська](../uk/33-valkey-a-metadata-server-without-postgresql.md) · [← Previous](32-upgrades-and-version-compatibility.md)
