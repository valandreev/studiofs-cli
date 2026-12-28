# Headless backup CLI

## Goal and plan

Expose ADR 0022 on Linux using the existing discovery binding, private replica and exclusive local target. Keep the source role API unchanged. Report intake separately from delivery. Exercise process signals, restart and failure using isolated directories beside the executable.

## Progress and validation

- [x] CLI parsing and role setup
- [x] Bounded progress reporting and graceful shutdown
- [x] Disposable two-controller process test
- [ ] Independent exact-commit review (record verdict in handoff)

No tier changes or mounted tests. Recover from interruption using the existing transactional inventory.

## Design and recovery

On Linux, dispatch the foreground service without starting daemon tracing or a platform runtime. Use the existing fresh discovery database and the unchanged BackupSource::open API. Keep the role and inventory in separate private directories under the persistent client root. Do not place either under the destination. Do not register writers. The integrator owns the independent first-open marker and anonymous replica lifetime work.

The worker updates aggregate counters in the same transaction as the queue and initializes them by streaming existing pending rows once. The received cursor can lead delivery. Persist the last fully delivered cut only after complete verified coverage with no pending job and a matching head. The status stream uses a single watch value, including staging bytes and per-cycle failures, without opening another database. SIGINT or SIGTERM cancels intake, drops any private stage and leaves the durable obligation for the next process.

## Validation procedure and evidence

Use CARGO_BUILD_JOBS=2. Keep the disposable provisioning procedure from backup-source.md, with dedicated PostgreSQL, Valkey and RustFS containers on random loopback ports. Set BACKUP_FIXTURE_BINARY to the absolute path of the newly built executable. The ignored CLI case creates an isolated client root and target beside that executable, clears the environment of child processes and closes stdin.

- cargo test -p studiofs --bin studiofs backup_cli initially failed to parse the command. One parser test passed after dispatch was wired.
- cargo test -p studiofs-data --features studiofs-meta/redis --lib backup_ initially passed 14 with one failure on the missing backlog counters. All 15 passed after transactional accounting.
- cargo test -p studiofs --test backup_cli built the executable and passed the missing-discovery check.
- cargo test -p studiofs-data --features studiofs-meta/redis --test backup_source backup_source_live -- --ignored --test-threads=1 passed both previous two-writer cases.
- cargo test -p studiofs-data --features studiofs-meta/redis --test backup_source backup_cli_live -- --ignored --test-threads=1 exercises both controllers in one test. The live process checks actual discovery, refusal of missing and swapped targets, reported lag with a missing object, a newer published replacement and refusal of changed principal. A 1 Mbit/s limiter allows observation of eight staged bytes before SIGTERM. Restart recovers the work. The first final-status assertion exposed one active file reported after cancellation. Clear the stopped stream counters while retaining the pending obligation.

Service deployment instructions are in [backup.md](../backup.md). The tested worker runs directly on Linux with containerized dependencies. No remote filesystem, privileged mount, native desktop or tier heat qualification is included.

The corrected CLI process case passed on both controllers including zero active files at shutdown. cargo fmt -p studiofs -p studiofs-data -- --check, cargo check -p studiofs -p studiofs-data and cargo clippy -p studiofs -p studiofs-data --all-targets -- -D warnings passed.
