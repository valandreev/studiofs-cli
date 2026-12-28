# SFS-1270 follow-up

## Linux live prune and rebootstrap, 2026-12-28

Both PostgreSQL 18 and Valkey passed a focused live gap check. This supplements the [Docker offline comparison](backup-recovery-linux.md) recorded at `fd0764351f9f13b8683b1101966070b7b99b8ffb`. The backup executable ran directly on Linux against disposable loopback controller and RustFS containers. Its SHA-256 matched the recorded build of `75230c1fb8c90ef34a468f1e05013455620044a5`. The existing synthetic writer and binary were reused without a build. Each destination and private client root lived in a new disposable directory beside the executable.

1. Discover independently, start backup and wait for current cut 1. Record the sparse file's inode and SHA-256. Suspend only the backup child with SIGSTOP and confirm its stopped process state.
2. Publish directory removals and an ACL denial, then restore access and recreate one directory. Let the writer's normal [maintenance loop](../../crates/studiofs-meta/src/pg_engine/lifecycle.rs) run the [fenced prune step](../../crates/studiofs-meta/src/pg_engine/event_log_pruning.rs). Observe the published checkpoint and durable floor directly in PostgreSQL metadata_state or the Valkey volume metadata hash. Require both to reach 3. No direct metadata edits or history deletion by the harness.
3. Publish a new directory via eager event flush. Require head 4, checkpoint 3 and floor 3 before SIGCONT. Verify that the old destination still contains the removed directory. Resume the same PID. Its local cut is below the floor, requiring [checkpoint replacement and tail replay](../../crates/studiofs-meta/src/pg_engine/backup_source.rs).
4. Require phase `reconcile`, status `current`, received and delivered cuts 4, zero lag and zero pending jobs. Check the exact top-level names, absence of the removed directory, presence of the recreated and tail directories, and unchanged sparse file inode and digest. Terminate the worker cleanly.

| Controller | Initial head / checkpoint / floor | Before resume | Final received / delivered |
| --- | --- | --- | --- |
| PostgreSQL | 1 / 1 / 1 | 4 / 3 / 3 | 4 / 4 |
| Valkey | 1 / 1 / 0 | 4 / 3 / 3 | 4 / 4 |

Valkey also emitted a working record at received cut 4 and delivered cut 1 before reporting current. The unchanged inode and digest demonstrate file retention. No network byte measurement was taken for this follow-up. Rerun after the separate role-marker and replica lifecycle work is integrated. Tier qualification remains blocked on SFS-1269.

## Native local smoke checklist, pending

The tested CLI exposes backup only on Linux. Run these steps on each owner-provided native stand once a build supports that platform. If `studiofs backup --help` is unavailable, record the build and blocker and stop. No Windows or macOS pass is recorded here.

1. Record OS, local filesystem, executable version and digest. Use a new disposable directory next to the test binary. Set `STUDIOFS_CLIENT_ROOT` to a private child and provision an empty sibling destination with spaces in its name. Use only the synthetic fixture. Do not mount a source.
2. Run `studiofs discover <volume> --meta <fixture-url>` and `studiofs backup <volume> "<local directory>"`. Keep connection details out of evidence. Require prompt-free startup, an empty directory, sparse content and a matching independent file list and hashes.
3. Interrupt a throttled same-size rewrite with Ctrl+C while bytes are staged. Check that the previous file remains intact. Restart with the same root and target. Confirm pending work drains, a separate file progresses and a deleted then recreated path survives. Rename the destination away, verify degradation without fallback writes, restore it and require current status with matching cuts and no pending work.
4. Stop the worker and fixture services. Compare ordinary paths, types, lengths and SHA-256 against the independent expected tree, excluding only the root ownership marker. Use `shasum -a 256` on macOS or `Get-FileHash -Algorithm SHA256` on Windows. Retain redacted status and differences before cleaning only the fixture.

Keep SMB and NFS out of this local check. Direct FTP, FTPS and SFTP remain deferred. This evidence does not close SFS-1270 or SFS-1271.
