# Published mirror reconciliation and follow

## Purpose and scope

Implement ADR 0022 in the Linux headless worker. Keep the private source replica, durable destination inventory and exclusive target from the preceding batch. Leave CLI, heat reporting and native qualification separate.

## Progress and plan

- [x] SFS-1266. Walk a frozen local cut in pages. Compare delivered paths and bytes, coalesce work and acknowledge coverage transactionally. Authorize removals separately after catch-up.
- [ ] SFS-1267. Follow ordered replay, skip unchanged cuts, throttle payloads and retry pending paths fairly. Force reconciliation after restart or lost coverage.

## Validation and recovery

Use focused studiofs-data tests and independent ordinary filesystem reads beside the test binary. Use dedicated disposable loopback controllers and encrypted RustFS payloads. Exercise interrupted coverage, unavailable output, concurrent publication, missing bytes and restart. Preserve prior good bytes on uncertainty. Reopen from local inventory and rebuild coverage when in doubt.

## Evidence and decisions

The scratch path and inode index, queue changes and received cut use one redb commit. An incomplete view permits visible copies but grants no delete authority. Removals verify raw absence, successor delivery and destination identity again. The single worker processes up to 128 jobs per cycle.

Initial cargo test -p studiofs-data --features studiofs-meta/redis --lib backup_ failed for missing managed files and lost capacity classification (12 passed, 2 failed), then passed 14. Both cases in cargo test -p studiofs-data --features studiofs-meta/redis --test backup_source backup_source_live -- --ignored --test-threads=1 failed on zero initial delivery after provisioning the Valkey schema and using writer-allocated object IDs. Both passed, then failed on a missing ancestor during nested removal. Both passed after checking raw absence at the first missing component. These runs covered missing object deferral, restart, same-size rewrite, local inode reuse with retired payloads, ACL loss, independent ordinary bytes and foreign file preservation.
