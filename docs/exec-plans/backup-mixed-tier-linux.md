# SFS-1269 partial Linux evidence — original-key mixed-tier reads

The existing backup process delivered both generations on PostgreSQL and Valkey.
This qualifies the read-through subset only. The tested build predates automatic
heat and recall integration.

## Fixture and controls

- Linux, PostgreSQL 18.7 and Valkey 9.2.1, separate synthetic volumes. Reused
  `target/debug/studiofs` 0.3.5-dev.16 at `75230c1fb8c90ef34a468f1e05013455620044a5`
  (SHA-256 `fe27297ebf6c8f45999085189cf90a48603b9e874a0617d0b0cf6b3a2cb3a8e0`).
  No crate changes through `33e5de3f`. Reused the [recovery fixture](backup-recovery-linux.md)
  writer (SHA-256 `db8d52c89e2d2636b519b82bba5b23c080abc1f9a9cc631c489d6c2df4eb3b1d`).
- Two disposable RustFS 1.1.0 containers, revision
  `6fcef9a75995e4e97ac5c65b07c06ab853b0b8af`, image ID
  `sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620`,
  512 MiB tmpfs each, scanner start delay 2 s and cycle 3 s. Following SFS-1242,
  the operator configured S3 tier `ARCH1242` at Docker-local `http://cold:9000`,
  bucket `sink1242`, prefix `archive`. Original bucket `backup-fixture` had one
  day-zero transition rule for nonempty objects tagged `tier=move` under any prefix.
  Backup had only original endpoint access. No remote tier credentials were supplied to it.
- Local run `python3 target/mix69/test.py p v` used untracked instrumentation
  (setup, operator scripts, relay, run.log and runtime retained under `target/mix69`).
  Discover ran against the loopback controller before media publication. Each
  client had private HOME and STUDIOFS_CLIENT_ROOT and an empty ordinary mirror
  beside the binary under a temporary directory. No mount or FUSE.
- For each 64 MiB publication, the operator listed the 16 newly added encrypted
  fragments, tagged only the first in lexical order (initially untagged STANDARD),
  waited for ARCH1242 on the original key and one new sink object, then hashed
  its encoded body directly **before** measurement. Each generation had its own
  transitioned fragment. Only the operator queried the sink directly.
- Ran `studiofs backup <volume> <mirror> --download-mbps 64`. After initial
  delivery and two idle polls, stopped only the backup PID with SIGSTOP,
  confirmed stopped state, published the same-size rewrite and finished tier
  placement, then resumed that PID with SIGCONT. This controls placement before
  download. Cut 3 was an incremental change delivered in the CLI's reconcile
  phase, without a restart. It does not establish event-only processing.

## Results

| Controller | Cut / phase | Seconds | GET 200 | Response bytes | Sink eth0 TX delta (bytes) |
| --- | --- | ---: | ---: | ---: | ---: |
| PostgreSQL | 2 initial | 14.81 | 18 | 67,113,028 | 4,200,731 |
| PostgreSQL | 3 reconcile | 15.17 | 16 | 67,112,672 | 4,200,533 |
| Valkey | 2 initial | 18.22 | 18 | 67,113,028 | 4,200,533 |
| Valkey | 3 reconcile | 14.56 | 16 | 67,112,672 | 4,200,533 |

Each window ran from launch or resume to current, including relay and status
latency. Delivered, received and source cuts agreed with zero pending jobs,
lag and retries. Two subsequent current polls per window saw zero S3 calls.
The loopback relay forwarded signed requests to the original server and counted
response bodies. Across all 68 recorded calls only GET 200 occurred, with no
observed backup restore, promotion, tagging or source write request. All 16
original keys were fetched in each window. The transitioned key's single GET
matched the operator's sink SHA-256 for the 4,194,542-byte encoded fragment.

| Controller / cut | Encoded SHA-256 shared by sink and original-key GET |
| --- | --- |
| PostgreSQL 2 | `47336836525770a799bc84b9f5a0cba86ab305b4068f21f5da6cbd96fac2821b` |
| PostgreSQL 3 | `7028eed66191bd18e50b565b5cd6728ba2adeb4b7f0bac00b8fdeead593fc5ea` |
| Valkey 2 | `89a545f60d194b700817e0ba6633efe45e42e6adbc4be80dbf5ddc0c9ea9916f` |
| Valkey 3 | `7c57f5919a996a405b121164f0f9dd48e907275611fe33102ce3c72ef0599e73` |

Before and after each window all 16 HEAD tuples matched (class, restore, ETag,
length). One remained ARCH1242 with tag `tier=move`, 15 reported STANDARD
(including omitted class), and all lacked x-amz-restore. The sink interface
counter includes protocol and incidental traffic. No usable provider request
logs were available. These observations support read-through but cannot show
physical hot occupancy, billable traffic, internal provider actions or a
controller write audit.

Independent ordinary-file SHA-256 checks passed on both controllers. Media
block i (0–15) repeated byte 20 × generation + i for 4 MiB. The 16-byte side
file contained four bytes of value 20, four zeros, four of value 21 and four zeros.

| File | Expected and observed SHA-256 |
| --- | --- |
| media generation 1 | `58384253608231ad0152a8b37ce7b3b47f4b91ed9bb8007adac31793881de035` |
| media generation 2 | `823e9c78fb2ffd0c11eab5163163ae221fd9d6b81196fb952f13f1e49161638e` |
| side both generations | `cdca82985362906d980d7d1abe739b6f28576164deab684a91fbd1e0d0b3c2bd` |

## Remaining gate

[Backup reads](../../crates/studiofs-data/src/backup_source.rs) charge encrypted
bytes with the background flag (`charge_download_bytes(..., false)`). Treat
downloads as maintenance traffic. The configured limit and elapsed observations
do not prove instantaneous throttling or priority under contention. Recheck on
the integrated build with explicit workload origin and automatic recall enabled.
Demonstrate that repeated backup reads alone cannot cast foreground heat votes
or initiate recall, while qualifying foreground reads still can, and measure
foreground priority under load. Native and remote targets remain outside this run.
