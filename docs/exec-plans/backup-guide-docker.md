# SFS-1271 Linux guide acceptance

Read the [English](../backup.md) and [Ukrainian](../backup.uk.md) commands
against the container's actual help. Built `cargo build -p studiofs --bin studiofs`
from `a228e30fc9bd742730093f9ef89d68190a74858a` with two jobs and dev debug
symbols disabled. The worker reported `0.3.5-dev.3 (a228e30f)`, SHA-256
`236309bb7c31474aad9a6c24544c6c5bb7ebae71ff99d80fb7afae09b5f9abad`.
The follow-up changes are documentation only.

## Operator setup

Reused the synthetic publisher and final expected tree from the
[earlier recovery exercise](backup-recovery-linux.md). PostgreSQL 18,
Valkey and RustFS 1.1.0 ran in disposable containers on loopback ports.
An Ubuntu 26.04 worker used host networking for these endpoints, a read-only
root filesystem, 512 MiB memory limit, UID 999, no effective capabilities,
no-new-privileges and no /dev/fuse. The executable and its linked libfuse3.so.4
were mounted read-only. No source filesystem was mounted.

The first private bind directory failed the write check before discovery
because rootless Docker mapped UID 999 differently. A one-shot offline
initializer set mode 0700 and ownership 999:10 on a fresh Docker volume with
only CAP_CHOWN. The unprivileged worker used that volume at /case/run beside
/case/studiofs. Each discovery used its own persistent client directory and
a separate empty sibling output directory. Only the controller URL, volume
and local paths varied from the quick start. The fixture supplied a
credential-free loopback controller URL directly to discover. No controller
URL argument was passed to backup.

## Focused repeat

Use the guide's 100 Mbit/s option. Run the CLI as a foreground process
inside the worker and send SIGTERM to its PID. Restart in the same container
and mount namespace. This checks process restart, not container recreation,
supervisor policy or remount recovery. Keep the earlier interruption,
target-swap, collision and pruning evidence separate.

| Controller | Initial | Restart after rewrites | ACL denial | Access restored | Restarted / fresh after tail |
| --- | ---: | ---: | --- | ---: | --- |
| PostgreSQL | 2 | 5 | degraded at 6 | 7 | 8 / 8 |
| Valkey | 2 | 5 | degraded at 6 | 7 | 8 / 8 |

Both writers began at checkpoint 1. After the initial copy, stop the worker,
publish two same-length replacements and update the sparse file. Restart
without rediscovery. Check both latest hashes. At cut 6 deny access to one
directory while deleting two others. Both old directories survived incomplete
coverage. Restore access and recreate one deleted path. Only the confirmed
deletion disappeared. Discover again with separate state at checkpoint 7,
then publish the tail directory. Both checkpoint readings around tail
publication were 7. The restarted and fresh processes delivered 8. All
current records had equal source, received and delivered cuts, zero pending
jobs and lag, healthy target and no attribute loss. Six SIGTERM stops
reported stopped and exited successfully.

## Offline recovery

Exit both synthetic writers, remove both controllers and RustFS, and check
that no StudioFS process remains in the worker. Run find and sha256sum on
each of the four outputs. Export only those directories with docker cp.
Remove the worker and its volume. Run the [offline checker](../../tools/backup_native.py)
on all four exports, then use cp -a to copy the six expected user entries
from the fresh Valkey export into a separate empty directory. Omit the marker.
All four original listings, four exports and the recovery copy matched the
independent oracle. The four empty directories were after-checkpoint,
collision, empty and reborn.

| File | Bytes | SHA-256 |
| --- | ---: | --- |
| media | 67,108,864 | `d0cc658e6c4e0f8f0e85dd3ce51be14e454e118ee39ea1edb6e9e2a065fd94f4` |
| side | 16 | `0585b9e7bc3fa88bb6b33a9791b2ae6382f50e16a42b064e258d3a156bd585c7` |

Local evidence is retained under `target/guide1271` (build, runtime, case,
run.py, log and cleanup records). This exercise covers ordinary local Linux
storage only. Native platforms, mounted shares and direct protocols remain
outside this result.
