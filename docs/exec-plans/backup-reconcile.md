# Published mirror reconciliation and follow

## Purpose and scope

Implement ADR 0022 in the Linux headless worker. Keep the private source replica, durable destination inventory and exclusive target from the preceding batch. Leave CLI, heat reporting and native qualification separate.

## Progress and plan

- [x] SFS-1266. Walk a frozen local cut in pages. Compare delivered paths and bytes, coalesce work and acknowledge coverage transactionally. Authorize removals separately after catch-up.
- [x] SFS-1267. Follow ordered replay, skip unchanged cuts, throttle payloads and retry pending paths fairly. Force reconciliation after restart or lost coverage.

## Validation and recovery

Use focused studiofs-data tests and independent ordinary filesystem reads beside the test binary. Use dedicated disposable loopback controllers and encrypted RustFS payloads. Exercise interrupted coverage, unavailable output, concurrent publication, missing bytes and restart. Preserve prior good bytes on uncertainty. Reopen from local inventory and rebuild coverage when in doubt.

## Evidence and decisions

The scratch path and inode index, queue changes and received cut use one redb commit. An incomplete view permits visible copies but grants no delete authority. Removals verify raw absence, successor delivery and destination identity again. The single worker processes up to 128 jobs per cycle.

Initial cargo test -p studiofs-data --features studiofs-meta/redis --lib backup_ failed for missing managed files and lost capacity classification (12 passed, 2 failed), then passed 14. Both cases in cargo test -p studiofs-data --features studiofs-meta/redis --test backup_source backup_source_live -- --ignored --test-threads=1 failed on zero initial delivery after provisioning the Valkey schema and using writer-allocated object IDs. Both passed, then failed on a missing ancestor during nested removal. Both passed after checking raw absence at the first missing component. These runs covered missing object deferral, restart, same-size rewrite, local inode reuse with retired payloads, ACL loss, independent ordinary bytes and foreign file preservation.

## Follow implementation and checks

The replica records at most 4096 affected file inodes for one contiguous replay interval. The local index handles ordinary rewrites. Namespace changes, ambiguous aliases, invalidated hints, reconstruction and the five-minute integrity check take the conservative full local walk. No remote lookup is needed to compare each inventory row. The follow loop owns one stream, shares the existing transfer budget (100 Mbit/s by default), reports failed cycles and backs off from one to eight seconds. The walk limits depth to 256 and uses 128-entry pages. The durable index and outstanding work use disk proportional to the tree and distinct pending paths. The cursor records intake, never delivery.

Both live cases initially rescanned an idle cut. After fixing this they passed coalescing, cancellation and concurrent recreation. Both then exposed a retained child under a recreated directory. Walking the newly authorized parent and requiring exact raw absence removed that stale managed child safely. The 129-directory case cancels during traversal, verifies rollback, then exercises 128 plus one deliveries and rejects a head behind the durable cursor. The two-writer outage case initially returned an error on detachment. The follow loop now reports the error and waits for the same target to return. A cancelled limiter initially allowed a payload through (13 passed and one failed). The bounded reader returns encrypted byte counts and the backup reader now explicitly charges them. A short write followed by a full disk retains its distinct error.

Validation uses the same two filtered cargo test commands above plus cargo test -p studiofs-meta --features redis --lib -- backup_source decoded_replay_batches_reject_an_intra_page_gap. The latter passed seven tests with one separate ignored PostgreSQL test. Formatting, cargo check and all-target Clippy with warnings denied cover studiofs-meta and studiofs-data with studiofs-meta/redis. Live rebootstrap uses a fresh private replica. Replay gap rejection uses the coordinator unit control. No live event-log pruning, host mount, native desktop, remote target or production traffic. No CLI or heat integration.

Final focused run passed both live controller cases, 14 data tests and seven metadata controls. Checks and Clippy passed.
