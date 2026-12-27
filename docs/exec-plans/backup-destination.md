# Dedicated backup destination and durable work

## Purpose and context

Implement the destination side of ADR 0022 after the verified source reader. A user supplies two separate private directories, one for local state and an existing empty one for ordinary output. Only Linux local directories are qualified here.

## Progress

- [x] SFS-1263 root identity, ownership and containment
- [x] SFS-1264 verified publication and managed rename
- [ ] SFS-1265 persistent inventory, obligations and recovery

## Plan of work and interfaces

In studiofs-data, bind source UUID and effective principal to the destination marker and local database. Use Linux descriptor-relative operations and reject unsafe paths. Stage verified bytes beside the final file. Revalidate generation, sync and rename before acknowledging work. Keep a durable intent to resolve interrupted publication. Expose bounded pending work separately from the received metadata cursor. Leave scanning, authoritative deletion, services and CLI for later.

## Validation and recovery

Run cargo test -p studiofs-data --lib backup_target after each step. Use disposable directories beside the running test executable. Inject root replacement, failures and interruptions at actual boundaries. Verify ordinary output, durable state after reopen and unchanged sentinels. Never use privileged mounts or a real target.

## Decisions and discoveries

Use the existing verified copy factory with an owned staging writer. The mounted source and its replay cursor remain independent of destination state.

## Outcomes

Name guard failed before implementation. Three binding, component and capacity tests passed after the fix.

Rename identity initially rejected the same published content under a different name. Six local tests now pass. The live PostgreSQL and RustFS backup_source test verified ordinary packed and sparse bytes, missing source preservation, empty directories and a move reusing the same inode with one payload already retired.
