# Headless published source

## Purpose and context

Implement ADR 0022 through a source API only. Discovery provides a local FormatInfo binding. A private replica reads shared events without starting a writer. Published means the last committed payload visible to peers.

## Progress

- [x] SFS-1260 isolated session and replay
- [x] SFS-1261 bounded enumeration and stable generation
- [x] SFS-1262 verified stream with stale retry

## Surprises and discoveries

S3-only updates do not advance replay. Refresh through resolve_volume.

## Decision log

Use the shared backend factory without opening PgMetaEngine. Keep work inventory and destination outside this batch.

## Plan of work and interfaces

Add a session in studiofs-meta under pg_engine to access both backend adapters. Use exclusive private redb and foreign replay. Expose bounded paths and spans to a studiofs-data reader. No CLI or output publication.

## Concrete steps and validation

From repository root run cargo test -p studiofs-meta --features redis --lib backup_source and cargo test -p studiofs-data --lib backup_source. Use synthetic disposable loopback controllers for live tests. Expect no client registration, exact paths and bytes, and failure on stale authority or missing current payload.

## Recovery and outcomes

Rerun focused tests in fresh adjacent temporary directories. Remove only this run's named containers. Principal red (1 failure), then 2 library and 1 Valkey tests passed with --features redis --lib --test redis_mount_live backup_source -- --include-ignored. The private replica rebuilds on restart from a compatible checkpoint. Only identity persists here.

The exclusion test failed on .Trashes before filtering. The same metadata command passed 3 library tests and 1 Valkey test including a published file with a dirty then published same-size rewrite on PostgreSQL.

A closed ordinary writer database initially passed the discovery check. Requiring the fresh discovery counter made the PostgreSQL fixture reject it and accept a real discovered checkpoint. The metadata suite returned to 4 passing tests.

The payload test initially failed on encrypted bytes and the retirement test accepted stale work (2 failures). Both passed after implementing verified reads and bounded retry. The tests use encrypted OpenDAL memory objects and synthetic generation transitions. They do not prove a live object store, destination durability or a complete mounted workflow.
