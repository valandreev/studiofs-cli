# StudioFS Roadmap

StudioFS 0.2.0 was the first public release. The project now focuses on reliable
day-to-day studio workflows, incremental upgrades, and storage operations.

Check the [published releases](https://github.com/valandreev/studiofs-cli/releases)
for the latest stable version.

This is a high-level roadmap, not a fixed implementation schedule. Version
groups are planning labels, not release commitments. Workstreams may proceed
in parallel or move between releases as evidence and user needs change.
Safety, compatibility and release gates still apply. Linear tracks issue-level
scope and status; release notes describe what actually shipped.

## Existing foundation

StudioFS already has a local-first VFS, embedded `redb` metadata, PostgreSQL
and Valkey/Redis-compatible shared metadata backends, persistent payload caching
and background publication, Snapshot v2, remote encryption, frame-aligned encrypted
cold reads, platform bridges, runtime telemetry, and mounted benchmark/E2E tooling.
These are foundations to improve, not features to rebuild. PostgreSQL remains
the default; Valkey is an alternative per volume.

See the [architecture](architecture.md),
[mounted I/O contract](local-first-rust-contract.md),
[encryption contract](encryption-at-rest-contract.md),
[metadata and snapshots](metadata.md), and [Valkey operations](redis-operations.md).

## Released milestones

| Version | Delivered focus |
| --- | --- |
| [0.2.0](release-notes/v0.2.0.md) | First public release: local-first correctness, native Windows/Linux/macOS mounts, recovery, benchmarks and distribution baseline. |
| [0.2.1](release-notes/v0.2.1.md) | Linux VFS performance and POSIX behavior, cache/write correctness, native bridge and tray reliability. |
| [0.2.2](release-notes/v0.2.2.md) | Bounded, resumable standalone Janitor with progress, safe deletion and dry-run reporting. |
| [0.2.3](release-notes/v0.2.3.md) | Recoverable trash, shared logical quota, mutable S3 settings, live transfer limits and crash/replay fixes. |
| [0.2.4](release-notes/v0.2.4.md) | Local-only scratch layer via `.studiofsignore`, adaptive zstd payload compression and background cache scrub. |
| [0.2.5](release-notes/v0.2.5.md) | Persisted-format compatibility baseline, format 7, capability checks and an explicit legacy adoption path. |
| [0.2.6](release-notes/v0.2.6.md) | Maintenance: redb 5, OpenDAL, signing/HTTP transport, native dependencies and security updates without changing the adopted persisted-format identities. |
| [0.2.7](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.7) | Valkey metadata alternative; backend-neutral replication, notifications, locks and maintenance; offline metadata migration between PostgreSQL and Valkey with `dump`/`load`. |
| [0.2.8](release-notes/v0.2.8.md) | Mount access checks for 0.2.8 clients (older clients are not covered), cache and replay reliability, upload/Janitor safeguards and performance fixes. |
| [0.3.0](release-notes/v0.3.0.md) | Rolling mixed-version upgrades, `compatibility`, binary self-update (`upgrade`), metadata update (`mupdate`) and Jiff-based time handling. |
| [0.3.1](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.1) | Unified freshness-aware `status`, Doctor, non-mutating fsck checks, local diagnostic reports, installer, Linux FUSE ABI packages, Valkey daily snapshots and simultaneous live/snapshot mounts. |
| [0.3.2](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.2) | [Local Dashboard](local-status-api.md) for known volumes and a [tray indicator](tray.md) showing sync across mounts. |
| [0.3.3](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.3) | [Per-path sync and cache status](user-guide/en/22-settings-status-and-activity.md#check-a-file-or-folder) and `wait-synced` for scripted publication checks. |
| [0.3.4](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.4) | [`studiofs find`](user-guide/en/34-find.md) searches live mount metadata without downloading file contents. |
| [0.3.5](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.5) | [RustFS tiering](user-guide/en/rustfs-tiering.md), a soft hot-storage target and a [headless disaster-recovery mirror](backup.md) of current published files. |
| [0.3.6](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.6) | [Read-only external S3 storage attachments (BYOS)](byos.md), with local range caching. BYOS-enabled volumes require 0.3.6+ clients. |

GitHub Releases records publication. Some historical release notes in the
repository still carry draft labels. See each release for its verification limits.

For binary installation, platform requirements and verified artifacts see
[GitHub Releases](https://github.com/valandreev/studiofs-cli/releases) and
[release downloads](releases.md). Completed stabilization contracts and their
evidence remain applicable; a new release still requires its own validation.

## Stabilization baseline and known limitations

| Workstream | Focus | Canonical references and tracking |
| --- | --- | --- |
| Local-first correctness and recovery | Preserve same-mount visibility, local durability, background publication, and recovery under crash, disk-full, remote outages, and multi-client activity. | [I/O contract](local-first-rust-contract.md), [validation matrix](local-first-validation-matrix.md), [PG sync contract](pg-sync-contract.md); established validation families local validation and baseline audit. |
| Platform bridges | Stabilize Windows WinFSP, legacy macFUSE, and Linux libfuse3 using native mounted evidence and application workloads. FSKit remains experimental and deferred. | [Platform bridges](platform-bridges.md), [Linux parity ADR](adr/0004-linux-mount-targets-platform-bridge-parity.md), [Linux release gate](local-first-validation-matrix.md#linux-platform-release-gate); completed baselines Linux parity and Linux platform release gate. |
| Performance and responsiveness | Measure latency, throughput, CPU, RSS, cache behavior, and upload backlog on comparable hosts and real media workloads. | [Benchmark methodology](perf/benchmark-methodology.md), [benchmark validation](perf/benchmark-validation.md); baseline families performance report, throughput, and Windows metadata. |
| Public distribution | Complete licensing, provenance, dependency notices, and native driver distribution checks before public release. | [Contributing](contributing.md); [native distribution terms](legal/platform-distribution.md). |

The validation families above include completed work. Their contracts and evidence
remain the stabilization baseline; linking them does not reopen those issues or
imply that every platform gate has been rerun for the current revision.

### Known limitations and validation gaps

- Local acceptance, local durability, and peer availability are distinct states.
  Snapshots and metadata dumps alone are not a complete metadata-plus-payload
  backup strategy. The 0.3.5 mirror follows deletions and keeps no history.
- Platform and application compatibility require native workload evidence.
  Linux support distinguishes the FUSE ABI 3/4 release packages; use the
  current [platform requirements](releases.md#install-the-platform-requirements).
  Windows per-file ACL persistence/SetSecurity is unsupported;
  existing volume roles should not be mistaken for per-file Windows ACLs.
- Historical parity results do not guarantee current cross-platform performance.
  The documented Windows metadata-create baseline is Windows-only and a manual
  sample; comparable Linux/macOS measurements remain a documentation evidence
  gap. The PG sync contract also retains high-RTT and sustained-write catch-up
  validation gates. Focused/unit success does not replace service or mounted runs.

## Migration and compatibility gates

- **Current metadata boundary:** shared format 7. PostgreSQL formats 5 and 6
  require [adoption with 0.2.5](user-guide/en/32-upgrades-and-version-compatibility.md#upgrading-a-volume-from-02x-to-025).
  Valkey volumes require clients from 0.2.7 onward.
- **Rolling compatibility:** within the supported previous-minor client window
  (0.2.5+ for PostgreSQL volumes in the 0.3.x line; Valkey from 0.2.7),
  existing clients must continue working on ordinary files as a newer client
  introduces optional capabilities. Evolve metadata additively, track schema,
  event, object-format and capability identities explicitly, and prove mixed
  client operation. Older clients may not see or use new features; do not expose
  unsupported mutations to them. The exact conditions are in
  [persisted-format compatibility](persisted-format-compatibility.md).
  The historical 0.3.0 rollback qualification is not a general downgrade
  guarantee for later releases.
- **Metadata backend parity:** apply new shared features to PostgreSQL and
  supported standalone Valkey/Redis-compatible servers. Provider capabilities
  must be checked, not assumed. Valkey capacity/sizing and server support
  limitations remain in the [operator guide](redis-operations.md).
- **FSKit:** the experimental macFUSE FSKit backend remains deferred.
  The [bridge document](platform-bridges.md#macos-backend-selection) records
  upstream limitations on crash/restart and mounted operations. After the
  upstream blockers are resolved, revalidate lifecycle and mounted semantics,
  evaluate the planned zero-copy path, and compare native benchmarks before a
  GO/NO-GO decision. Default promotion and removal of legacy macFUSE are
  gated follow-ups; legacy macFUSE stays the default meanwhile.

## Storage and recovery in 0.3.5

On a configured, unversioned RustFS 1.1.0 source, `studiofs tier` sets hot
or cold policy for files and directories. New entries inherit directory policy.
StudioFS tags eligible published objects and RustFS performs the transition.
The optional hot target guides automatic selection. It cannot guarantee
physical occupancy or immediate reclamation. Keep an independent backup.

After discovery, run `studiofs backup <volume> <target>` without a mount
to mirror the latest published tree into a dedicated directory. The worker
follows published changes, including deletions. The copy excludes unpublished
edits, scratch, trash and snapshot history. It cannot restore the original
metadata service or object layout.

Use a local path or persistent Docker volume. Linux same-host mounted SMB
checks passed with attribute loss. Mounted NFS on Linux remains untested.
Network destinations on macOS and Windows remain unqualified. Direct FTP,
FTPS and SFTP destinations are deferred. See the [backup guide](backup.md).

## External storage attachments in 0.3.6

BYOS presents an external S3-compatible bucket or prefix as a shared read-only
directory. Reads cache ranges locally without importing the originals. An
explicit copy into an ordinary directory creates a StudioFS file. External
originals are excluded from the hot quota, snapshots and backup mirror; retain
independent copies at the source.

BYOS-enabled volumes require StudioFS 0.3.6 or later on every client. Ordinary
volumes retain the [rolling compatibility window](persisted-format-compatibility.md).
See the [BYOS guide](byos.md) for the supported behavior and limitations.

## Planned releases

### 0.3.7 — Performance & Resource Efficiency

Measure client throughput, playback latency, CPU and memory use, local I/O
and controller metadata costs across Windows, Linux and macOS. Use those
measurements to prioritize improvements while preserving durability and
compatibility.

## Further proposals without a committed release

- Online cache resize that preserves dirty, pinned, and unpublished data and
  reports when the requested capacity cannot safely be reached.
- Extend installation and saved-mount workflows, including optional auto-mount.
  Standalone installers and binary self-update are already available.
- Extend shutdown guidance and tray/workflow integration on top of the
  existing sync-health model.

### Possible 0.4.x — creative workflows and cache management

- Resumable online cache relocation with safe cutover and recovery of upload
  backlog; user-directed warmup/pinning with visible capacity costs. Build on
  the [existing cache](cache.md).
- Project-aware prefetch through optional DCC helpers, using existing sequence
  prefetch; portable volume
  and path identities without promising automatic rewriting of application links.
- Snapshot browse/diff and individual file restore; lock-owner/status UX,
  read-only workspace profiles, and measured creative I/O presets. Extend existing
  snapshots, locking, and ACLs.
- Distributed peer cache (0.4.x, exact release TBD): investigate optional
  sharing of verified cached data between StudioFS clients on a LAN, with S3
  fallback and no separate cache server. Keep writes and shared metadata independent;
  qualify correctness, performance and failure behavior before adoption.

### Possible 0.5.x — studio operations and external access

- Browser access for external collaborators and evaluated WebDAV/SFTP gateways;
  optionally a separate S3-compatible API for logical files. Internal encrypted
  bucket fragments are not a public logical-file API.
- Build on headless published-file access from the backup worker,
  preserving namespace and publication semantics across portals and gateways.
- An optional management hub, identity/device provisioning and revocation, and
  fleet health/version visibility. Keep direct self-hosted deployments with S3 and either PostgreSQL or Valkey
  viable; a hub must not become a foreground I/O dependency.
- Full metadata-plus-payload backup/restore drills beyond the current file mirror,
  direct FTP/FTPS/SFTP backup destinations, storage health and
  provider-dependent cost visibility, and resumable S3 provider migration with
  integrity checks and explicit cutover/rollback gates.

### Possible 0.6+ — performance and scale research

- Benchmark-driven WAN upload concurrency/batching, encrypted range-read
  improvements beyond the implemented baseline, and adaptive RAM/SSD placement.
- Small-object packing only if measurements justify read, encryption, metadata,
  and garbage-collection complexity. This roadmap is not a
  commitment to revive chunk grouping.
- Multi-volume runtime sharing where deployments demonstrate a need.
- Fast same-volume copies that share immutable payloads instead of downloading
  and uploading file contents again. Start with an explicit copy operation;
  gate implementation on copy-on-write isolation, encrypted object identity,
  shared-reference accounting, snapshots, and garbage-collection safety. This
  is distinct from automatic content deduplication.

### Long-term research

Offline project preparation and safe reconciliation, explicit recoverable
conflict versions, multi-region storage/failover, content
deduplication, and pipeline hooks/events remain exploratory. Define concurrent
writer, integrity, availability, encryption, and authorization limits before
committing to these features. FSKit stays deferred under the gate above.

OS-backed encrypted local storage for metadata, payload cache, and upload staging
is also exploratory, starting with one platform and a demonstrated need beyond
normal system-disk encryption. This would extend the current
[encryption contract](encryption-at-rest-contract.md), which intentionally leaves
local state in plaintext; it needs explicit unlock, key-recovery, startup, and
performance rules before becoming a product commitment. Reuse OS encryption
rather than introducing a custom cipher or changing remote encryption.

## 1.0 readiness

Readiness depends on demonstrated data safety and recovery under crash, network
loss, disk pressure, and multi-client workloads; a tested upgrade/support policy;
verified PostgreSQL/Valkey + S3 disaster recovery; current cross-platform performance
and application compatibility evidence; and clear operational/security guidance
backed by long-running production-like validation. It is a quality milestone,
not a bucket that commits every proposed feature to 1.0.
