# Bounded shared demand and native recall

## Goal

Consume the reviewed [shared ranges](../sfs-1252-shared-demand.md) in the qualified [coordinator](sfs-1254-churn.md). Only RustFS can move bytes. Preserve foreground autonomy, accounting uncertainty, protection and replay.

- [x] Verify both parent commits and the exact patch union before integration.
- [x] Reject cache retirement on incomplete cardinality.
- [x] Match repeated exact ranges to the current published payload. Prioritize manual protection and charge full encoded lengths.
- [x] Exercise native temporary return, guarded renewal and takeover on both controllers. Keep runtime scheduling disabled.

## Integration and decisions

The local merge 76bc41f344796c6c0b5569ffb5d7dead668ec298 joined 45ea90ac and 1e8e17c0 with no conflict. The staged binary diff matched 6e89984c..1e8e17c0 exactly. The leaf and its two commits remain reachable independently.

The opt-in worker completes the inventory before reading one controller view. This keeps a long HEAD pass from consuming the lifetime of a recent hint. One foreground observation contributes zero even for a very large read. A positive same-session score can spare the same owner and object from selection. It can never authorize restore alone. A restored serving checkpoint in the live fixture exposed published payloads through the overlay. A successful handle read without a pending content epoch can send that immutable hint to the shared reporter. It does not count as a local base hit. The coordinator checks the exact clipped range against one bounded current base chunk, its settled owner generation and policy, the controller reference and protection checks, and the original selection receipt. Writes, anonymous reads and read-only snapshot mounts cannot request promotion. An arbitrary application reading via an OS mount is indistinguishable from a foreground user. Headless backup must use its maintenance path.

Before requesting one day of temporary service, the coordinator reserves the full encoded length against the exact inline or journal receipt. Existing pending work and late protection take priority. A current manual hot renewal precedes discretionary recall. A completed restore already counts in full. A qualifying read can renew an existing return within two days of its deadline to three days. This window accommodates RustFS rounding and does not prove expiry. Only a newer future deadline demonstrates renewal. An expired or missing header never earns savings. The soft target uses conservative logical encoded charges. It makes no claims about disk usage or hard write limits.

The original endpoint receives canonical HEADs, tag and lifecycle reads, integrity GETs and a fenced RestoreObject POST. Each candidate verification can read an entire encoded object and the adapter verifies again before POST. Accounting and verification consume background bandwidth. One pass considers at most four distinct qualifying demand candidates and submits at most one recall. No foreground controller queries, cross-endpoint copies, uploads, operator rule changes or selection edits are part of a demand recall. Subsequent explicit protection can still withdraw the owned selection. Reads use the original key throughout. RustFS performs the transfer.

A lost response or a crash between reservation and POST leaves the charge intact. A successor observes before acting. Unconfirmed recall moves to the per-key journal with no replay of a potentially charged POST. A missing confirmation can consume headroom indefinitely. Repeated original-key observations can establish temporary service later. If a volume accumulates unresolved reservations above tolerance, planning pauses. Automatic retry after an ambiguous result needs stronger provider evidence.

## Validation log

Under target/recall035 the original cardinality failure is in ../cardinality-red.log and the corrected retirement test in card-green.log. The first fixture attempts exposed an encoded versus decoded assertion and a missing checkpoint overlay observation. red6.log isolated that source. red7.log then observed the repeat but found no reservation. green2.log shows both controllers handling recall, takeover and renewal. park-red.log reproduced a crash before POST monopolizing the volume slot.

Run with the disposable loopback endpoints only, two Cargo jobs and debug symbols disabled.

```sh
cargo test -p studiofs-meta --features redis --lib -- tier::
cargo test -p studiofs-meta --features redis --test pg_engine_test_layout --test tier_policy
cargo test -p studiofs-vfs --features shared-demand --lib -- demand:: vfs::tier::cycle vfs::tier::budget --include-ignored --test-threads=1 --nocapture
cargo test -p studiofs --features shared-demand --test tier_live --no-run
cargo check -p studiofs-meta --features studiofs-meta/redis -p studiofs-vfs -p studiofs
cargo check -p studiofs-meta --features studiofs-meta/redis,studiofs/shared-demand -p studiofs-vfs -p studiofs
cargo clippy -p studiofs-meta --features studiofs-meta/redis,studiofs/shared-demand -p studiofs-vfs -p studiofs --all-targets -- -D warnings
```

Metadata unit tests passed (5), policy and layout passed (12 and 6), VFS demand, controller and budget tests passed (13). The 500 GiB case simulates 128,000 distinct four MiB reads through the reporter. No 500 GiB transfer took place. Both Cargo checks and all-target Clippy passed. The feature is off by default. No mount startup or dashboard is wired.

The same unoptimized VFS test executable ran demand_callback_latency with collection off and with shared collection and paired publication to disposable PostgreSQL and Valkey. Three interleaved runs per mode, 500 warmups and 5,000 measured four KiB handle operations per direction. In paired.log the median read p95 was 51.976 µs off and 52.343 µs on. Write p95 was 35.356 and 36.176 µs. Process CPU was 0.495 and 0.523 seconds. Peak RSS was 108,136 and 110,368 KiB. Read p99 varied from a median of 109.710 µs off to 60.361 µs on. These short runs on a shared host cannot establish a latency improvement or a production performance bound. Foreground callback timing excludes the coordinator pass.

The final tier_live executable ran with `--ignored tier_pages_recall tier_live_automatic --nocapture --test-threads=1`. Both tests passed against both controllers and the RustFS 1.1.0 pair (final.log, 173.95 seconds, test process 11.72 CPU seconds and 70,056 KiB peak RSS). This makes 39 distinct passing tests including the callback experiment. Ten nested 65,536-byte files encoded to 449 bytes each. Two transitions left 3,592 hot bytes. Takeover saw 449 reserved and 449 remote. Selective return then renewal left 4,041 hot and 449 remote, checked against fixture lengths and original-key states. Full decoded data and bytes 1001 through 4187 matched. The renewed deadline advanced by 172,800 seconds. The selected tag stayed unchanged through recall. A subsequent hot policy removed that tag and retained the same temporary service deadline. With another 449 bytes available, three maintenance reads and one foreground read did not restore the other object. A forged receipt was rejected. A simulated interrupted reservation on that object retained 449 pending with no duplicate POST. Takeover used separate clients in one process and provider failure used a closed loopback endpoint.

The disposable projects tierrecall035-400b37d and sfsrecall035-400b37d and the separate loopback heat test PostgreSQL container were removed. ids.log, heat-id.log, headers.log and cleanup.log retain identity and unchanged lifecycle and versioning evidence. No physical occupancy, actual post-expiry reclamation, remote B2, backup executable, OS mount or production qualification is implied.
