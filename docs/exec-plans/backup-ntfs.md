# Windows NTFS backup implementation

This plan extends [native targets](backup-native-target.md) at a228e30f for
SFS-1270. The operator supplies an existing empty local NTFS directory and a
trusted, separate persistent client root. Use the same volume and principal on
every restart. The Windows command runs headless and accepts Ctrl+C.

## Progress and decisions

- [x] Probe NTFS in a disposable directory. Classic rename cannot replace an
  open reader, even one allowing delete sharing. Marker sharing excludes
  cooperating writers. Attribute-only opens can still succeed.
- [x] Reproduce missing Windows command registration with the missing-discovery
  integration test. It failed before reaching the expected discovery message.
- [x] Put NT calls in studiofs-backup-ntfs using the already locked windows-sys
  bindings. Keep the inventory, digest and queue code in studiofs-data.
- [x] Hold source and inventory pins until shutdown. The private-state test
  originally moved the source after preparation. Validate original spelling
  before Windows path normalization. A separate test showed `output.` could
  otherwise claim `output`.
- [x] Run focused NTFS controls. All 18 backup_target cases passed, including
  interrupted writes, post-rename recovery, marker contention, junctions,
  hard links, case collisions and successful replacement with attribute loss.

## Review follow-up

The first native run used both disposable loopback controllers. Restarted
and fresh mirror trees matched the offline oracle. Review then exposed
three additional failure cases. A directory handle beneath the volume
passed the drive anchor check, an unverified stage reservation could be
overwritten on the next job and one invalid source name aborted a scan.
Each now has a focused regression. Check the volume GUID root before
walking, recover before reserving again and mark coverage incomplete
while delivering representable siblings. Close the disposition handle
before flushing the parent. A reader sharing delete access kept the name
listed after disposition. Require absence before retiring the inventory row. The read-only flag test now verifies the
read-only error category without mutating a real volume.

## Provisioning and limits

Use an existing private target owned by the process token user. Its DACL must
be protected with one explicit full-control allow ACE for that SID, no
inheritance flags. The adapter refuses a permissive target and never repairs
its permissions. It creates private backup state under the trusted client root.
Use ordinary local drive paths with exact case, no reparse components or
parent traversal. Keep the output exclusively under one writer's control.

The owner-only file ACE grants read/write, synchronize and delete access.
The owner execute bit adds FILE_EXECUTE. Modification time is observed at
100 ns precision. The inventory records representational differences.
A prior name is verified before a single handle-relative class 10 rename.
A conflicting open, unknown identity or alias stops publication. There is no
delete-first or copy fallback. A competing same-owner mutation between
verification and rename is outside this contract. Windows does not compare
the expected destination ID in this operation.

An inventory reservation precedes stage creation. A second transaction binds
the exact stage ID. If a crash leaves a file with only a reservation, preserve
it and refuse recovery pending inspection. Never remove files by prefix.
Directory flush succeeded on this local NTFS setup. Power-loss persistence,
network filesystems and privileged or hostile same-user interference remain
unqualified.

## Reproduction

Run `cargo test --locked -p studiofs-data --lib backup_target` and
`cargo test --locked -p studiofs --test backup_cli`. Use a disposable private
fixture for the [recovery sequence](backup-recovery-linux.md). While the
Windows worker runs, require target rename to fail. After shutdown swap in
a private empty lookalike and require refusal without new entries. Restore
the original target before restarting. Verify all four trees with
`python tools/backup_native.py --verify <stopped-mirror>` after stopping
both controllers and the disposable object store.
