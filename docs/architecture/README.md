# Architecture Working Documents

This directory holds focused architecture inventories and characterization maps supporting ongoing refactors. For the canonical system overview and contracts, see the parent `docs/` directory:

- [Architecture Overview](../architecture.md)
- [PostgreSQL Sync Contract](../pg-sync-contract.md)
- [Persisted-Format Compatibility Policy](../persisted-format-compatibility.md)
- [ADR 0018 — Version Identities and Capability Model](../adr/0018-version-identities-and-capability-model.md)
- [ADR 0019 — Backend-Neutral Shared Metadata Protocol](../adr/0019-backend-neutral-shared-metadata-protocol.md)
- [ADR 0020 — Redis-Compatible Durable Metadata Keyspace and Transaction Protocol](../adr/0020-redis-compatible-metadata-keyspace-and-protocol.md)

## Index

| Document | Purpose |
| --- | --- |
| [pg-metadata-inventory.md](./pg-metadata-inventory.md) | SFS-1033 inventory of `PgMetaEngine` (`crates/studiofs-meta/src/pg_engine*`), PostgreSQL call sites outside `pg_engine`, repository gates to preserve, and intended backend-neutral module boundaries. |
| [pg-baseline-characterization.md](./pg-baseline-characterization.md) | SFS-1033 characterization coverage map for baseline PostgreSQL metadata behavior. |
| [shared-metadata-protocol.md](./shared-metadata-protocol.md) | SFS-1034 backend-neutral shared metadata protocol and PostgreSQL mappings. |
| [backend-adapter-guide.md](./backend-adapter-guide.md) | SFS-1039 layering diagram, the traits and files a new shared metadata backend must implement, boundary gates, and parity measurements. |
| [redis-compatible-backend-feasibility.md](./redis-compatible-backend-feasibility.md) | SFS-1040 Redis OSS, Valkey, and Kvrocks transaction, durability, Pub/Sub, and memory feasibility evidence. |
| [redis-metadata-keyspace-protocol.md](./redis-metadata-keyspace-protocol.md) | SFS-1041 Redis-compatible durable metadata keyspace, encodings, atomic Lua protocol, crash recovery, and workload budgets. |
| [../redis-operations.md](../redis-operations.md) | SFS-1049 operator guide: required persistence, `noeviction`, 1 GiB VPS sizing, backup/restore, and the `studiofs compatibility` server report. |
