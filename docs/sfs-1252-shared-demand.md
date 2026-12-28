# SFS-1252 shared foreground ranges

The CLI includes both advisory observers by default.
The [local observer](sfs-1252-local-demand.md) alone has no peer traffic.
Build studiofs-vfs with `--features shared-demand` for the additional API
under `studiofs_vfs::vfs::demand::shared`. A writable Linux mount enables it with the [qualified mapping and target](manual-tier.md).

## Integration

A trusted owner calls `vfs.enable_local_demand().share(volume_uuid)` once.
A different UUID on the same observer returns None. Supply the actual stable
volume UUID and use a dedicated authorized controller connection with bounded
timeouts. The API does not discover the volume or grant controller access.
Construct `controller::Controller::Postgres(&client)` or
`controller::Controller::Valkey(connection)`. Call `initialize().await` once
during provisioning for the optional PostgreSQL table. Valkey needs no schema.

Call `publish(reporter).await` from a periodic background owner, for example
every five seconds with jitter. Skip missed ticks and conflicts. Reuse the
reporter across connection replacements. No queue, spawned task, durable
outbox or retries are attached to a mounted request. The owner controls
scheduling, transport security, cancellation and shutdown.

A coordinator can call `controller.read(volume_uuid).await` once per planning
pass and use `view.sample(RangeKey::Read { ino, object, file, payload, len })`
locally. Supply the exact file offset, immutable object ID, object offset and
caller length. Object identity is the selected payload generation. Reusing
the identical mapping in another inode revision shares evidence. No claim
is made about the entire file. Accepted writes use a separate key including
`reporter.session()`, inode, accepted epoch, file offset and length. They
cannot identify a published object. Never join them by inode or epoch alone.

A sample gives observed bytes, same-session revisits, youngest age in ms
and an integer score. Each session contributes its repeat count shifted
right once per 15 seconds since the last observation. One forward pass
contributes zero regardless of bytes. Different request boundaries can
miss reuse. Retries can resemble repeats. A zero score, None or an error
cannot establish coldness. The reporter and controller perform no placement
actions. The optional [background worker](exec-plans/sfs-1255-recall.md)
can request temporary service after a separate inventory and authorization
pass. It reads the view once after inventory and samples it locally.

## Bounds and failure behavior

Only caller bytes count, including resident payload hits. A mounted read
served through a checkpoint overlay without a pending epoch can also supply
a shared hint. It must match the immutable published base range before the
worker can act. The local base counter still excludes overlays. Unstamped handle windows, RAM fills, snapshots, maintenance copies,
scrub, prefetch and headless backup outside mounted callbacks contribute
nothing. A backup using the OS mount looks like any application. No atime
updates or new metadata lookups occur.

Each reporter has 256 read and 256 write slots. Contention drops observations.
A collision can replace a singleton. A repeat retains its bucket until the
60-second window from first observation ends. Each tick selects at most
32 rows per reporter, prioritizing revisits then recency. Sixteen sessions
fit per volume. Idle reporters skip empty updates and leave past samples
to expire. A seventeenth publisher must wait for expiry. A read scans
at most 512 rows per query. Publication replaces one session in a bounded
64 KiB postcard document under a fresh revision. Concurrent publishers
compare the previous document atomically in SQL or Lua. Losing a race costs
a tick. Replaying an already applied batch cannot add bytes. Restart creates
a new random session and old evidence ages out. The controller must be trusted
to store the document and provide time. Clients with write access could forge
advisory evidence. Keep this data separate from metadata authority.

Client wall clocks are unused. Local ages use monotonic time. The controller
samples its clock before snapshot assembly and rejects writes outside a
five-second interval. Readers discard future or expired samples and age
retained views monotonically. A controller clock jump can shorten or distort
the observation window. Valkey expires the volume key after 60 seconds of
inactivity. PostgreSQL retains one bounded row per participating volume
until administrative cleanup, with logical expiry on read and pruning on
the next publication. No metadata head or shared client schema changes.

## Reproduction

Use disposable loopback PostgreSQL with a local postgres test role and Valkey.
Set DEMAND_PG_PORT and DEMAND_VK_PORT only for these fixtures. The tests use
fresh random volume UUIDs. From the workspace root run

    cargo test -p studiofs-vfs --features shared-demand --lib demand:: -- --include-ignored --nocapture

The controller test uses a synthetic resident VFS file, two independent
connections per backend and 128,000 disjoint 4 MiB observations representing
500 GiB. It performs no scan payload IO. The ignored demand_callback_latency
test uses STUDIOFS_TEST_LOCAL_DEMAND=1 to enable local collection. Also set
STUDIOFS_TEST_SHARED_DEMAND=1 with both ports to publish to both services
every 250 ms during foreground calls. Leave both switches unset for idle.

## Linux synthetic comparison

Nine rotating rounds pinned each fresh unoptimized test process to CPUs 8
and 9. Each operation used 500 warmups and 5,000 timed 4 KiB handle calls.
Idle and local used the local-demand test executable. Shared used the
shared-demand executable with both controllers publishing 7–10 times
per run. Values are medians across runs. CPU is process user plus system
time and RSS is process peak resident memory from wait4, including fixture
setup and teardown and excluding the two database servers.

| Mode | Read p95 / p99 µs | Write p95 / p99 µs | CPU s | RSS KiB |
| --- | ---: | ---: | ---: | ---: |
| Collection off | 190.19 / 207.93 | 135.73 / 147.26 | 1.7110 | 106080 |
| Local | 199.99 / 216.93 | 147.71 / 164.88 | 1.7719 | 106240 |
| Shared | 193.96 / 207.77 | 138.90 / 150.44 | 1.7374 | 110856 |

Shared added 4,776 KiB of process peak RSS and 1.5% CPU time relative
to idle in these medians. Tails varied widely under machine load. Idle
write p99 ranged from 128 to 1,265 µs and shared from 139 to 959 µs.
These observations cannot establish latency parity or predict native mount
performance, large client populations or controller resource costs.

### Rerun after suppressing idle publication

A second set of nine rotating rounds on the corrected build used the same
method. Shared runs made 7–24 paired publication attempts per process,
including any skipped empty updates.

| Mode | Read p95 / p99 µs | Write p95 / p99 µs | CPU s | RSS KiB |
| --- | ---: | ---: | ---: | ---: |
| Collection off | 198.64 / 214.71 | 154.10 / 168.78 | 1.7273 | 105616 |
| Local | 203.26 / 217.01 | 155.91 / 172.83 | 1.7938 | 105840 |
| Shared | 212.30 / 224.31 | 156.88 / 169.35 | 1.8364 | 109332 |

Relative to idle, median process CPU time rose 6.3% and peak RSS rose
3,716 KiB. Read p95 rose 6.9% and p99 rose 4.5%. The variation between
the two experiments limits attribution of these differences to collection.
