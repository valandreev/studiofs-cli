# Dedicated backup destination and durable work

## Purpose and context

Implement the destination side of ADR 0022 after the verified source reader. A user supplies two separate private directories, one for local state and an existing empty one for ordinary output. Only Linux local directories are qualified here.

## Progress

- [x] SFS-1263 root identity, ownership and containment
- [x] SFS-1264 verified publication and managed rename
- [x] SFS-1265 persistent inventory, obligations and recovery

## Plan of work and interfaces

In studiofs-data, bind source UUID and effective principal to the destination marker and local database. Use Linux descriptor-relative operations and reject unsafe paths. Stage verified bytes beside the final file. Revalidate generation, sync and rename before acknowledging work. Keep a durable intent to resolve interrupted publication. Expose bounded pending work separately from the received metadata cursor. Leave scanning, authoritative deletion, services and CLI for later.

## Validation and recovery

Run cargo test -p studiofs-data --lib backup_target after each step. Use disposable directories beside the running test executable. Inject root replacement, failures and interruptions at actual boundaries. Verify ordinary output, durable state after reopen and unchanged sentinels. Never use privileged mounts or a real target.

## Decisions and discoveries

Use the existing verified copy factory with an owned staging writer. The mounted source and its replay cursor remain independent of destination state.

## Outcomes

Name guard failed before implementation. Three binding, component and capacity tests passed after the fix.

Rename identity initially rejected the same published content under a different name. Six local tests now pass. The live PostgreSQL and RustFS backup_source test verified ordinary packed and sparse bytes, missing source preservation, empty directories and a move reusing the same inode with one payload already retired.

The queue and recovery tests initially failed after reopening because the cursor and post-rename inventory were absent. The live test then found a completed move and pre-existing directory still queued. A single transaction now updates inventory and retires matching obligations. Each path has one pending value and one scheduling index. Move intake also retains a removal candidate for the old binding. No removal executor exists in this batch.

Nine backup_target tests and two backup_source unit controls passed. The isolated cargo test -p studiofs-data --test backup_source -- --ignored run passed with PostgreSQL and RustFS under the disposable fixture procedure in backup-source.md. Failure injection covers interruption before and after rename, failed replacement and capacity classification. No real remount, power cut, network filesystem or native desktop gate was exercised. The target assumes exclusive control by the mirror. Only owner permissions and file modification time are applied. Directory times, ownership, ACLs and extended attributes are outside this implementation.

## Review follow-up

The alias test failed on equal device and inode with different mount IDs (one failure, nine passes). The initial state/output disjointness guard now rejects that pair before opening mirror.redb. Availability checks retain mount identity. All ten backup_target tests passed. This is a simulated bind alias, with no privileged mount. Worker follow-up can avoid downloading a generation already committed ahead of intake and expose more specific mid-stream capacity errors.
