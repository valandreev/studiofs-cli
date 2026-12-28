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

Publication status is taken from GitHub Releases. The repository's 0.2.7 and
0.3.1 release-note files still carry historical draft labels; both versions have
published stable releases with downloadable artifacts. Publication alone is not
proof that every documented validation gate passed.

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
  backup strategy. A current-file disaster-recovery mirror is planned for 0.3.5.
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

## 0.3.2 — Local Dashboard and tray (merged, pending release)

- One passwordless, read-only loopback Dashboard for locally known volumes in
  the same client root, showing discovered but unmounted volumes as disconnected.
  It exposes synchronization, metadata, cache, transfer and recent-error status
  using the same diagnostics model as `status` and Doctor.
- Starts automatically with a mount, prefers port 11515 and falls back to an
  available port. `studiofs dashboard` opens it on demand; mounting does not
  open a browser. No remote management or login is planned for this local UI.
- One aggregate tray indicator per client root (and Windows desktop session):
  per-volume details, red when any mount has pending or failed sync, and a
  confirmed synchronized state only when every mount has fresh evidence.
  The menu opens the Dashboard; Windows also supports double-click. macOS
  and Linux use their native desktop menu behavior.
- Platform requirement alignment, macFUSE mount-warning cleanup, redb 5.0.1
  and Pyroscope 2.2.0 maintenance updates are included in main.

See [local status API](local-status-api.md), [tray indicator](tray.md) and
[diagnostics health model](diagnostics-sync-health.md). This is implemented
work, not a claim that release artifacts or every native release gate have
already been verified.

## Planned releases

### 0.3.3 — Per-path sync & cache status

- Extend `studiofs status` with path-scoped and optional recursive inspection
  of file and directory sync state, logical size, pending bytes and cached bytes.
- Add `studiofs wait-synced <path>` as a bounded publication barrier for
  pipeline jobs. It waits for captured work rather than every future write;
  it does not replace normal local durability or unmount guarantees.
- Expose read-only virtual status xattrs on platforms with suitable support;
  retain CLI/IPC access on all three platforms.
- Perform bounded inspection through the live mounted process, with no
  foreground remote lookups; incomplete or stale results must remain unknown.

The [per-path status and barrier ADR](adr/0016-per-path-sync-status-and-barrier.md)
is accepted. Implementation is still planned.

### 0.3.4 — Instant metadata search (`studiofs find`)

- Search the locally available namespace directly rather than making one
  native filesystem call per directory entry. Filter by name, type, size,
  modification time and depth; support script-friendly streamed output.
- Use the mounted process's serving view over diagnostics IPC and a safe
  local metadata query where applicable; do not open the same live redb
  database from a second process or require S3/metadata-server round trips.
- Measure million-inode traversal, bounded resource use and impact on
  interactive work. Add sync-state filtering after per-path status.

### 0.3.5 — Storage Tiering & Disaster Recovery

See the [draft release notes](release-notes/v0.3.5.md) for verification limits.

**Storage tiering**

- Support explicit file/directory tier policy, including inherited policy and
  provider-native storage classes or lifecycle tags where supported.
- Qualify provider capabilities first. In particular, evaluate RustFS hot
  storage transitioning to a remote S3-compatible cold tier (such as B2)
  while clients continue reading through the same S3 endpoint.
- Add optional `--hot-quota` as a soft occupancy target, independent of the
  existing logical volume quota. Estimate logical hot bytes from provider evidence,
  prioritize foreground I/O, and demote colder published objects with
  bounded work and hysteresis. A quota target is not a promise of immediate
  physical-space reclamation or a hard write limit.
- Read cold data on demand; selectively restore frequently used payloads
  rather than promoting a whole file for a single read. Show pending
  transitions, observed placement and errors in diagnostics.
- Keep immutable payload identities, encrypted data, snapshots, GC and
  mixed-version access safe. Never delete live data to enforce a hot target.

**Headless disaster-recovery backup**

- After `studiofs discover <volume> --meta "$CONTROLLER_URL"`, run
  `studiofs backup <volume> <path-to-backup>` on a separate machine or in
  a container. Export the current published namespace into ordinary readable
  files and directories without FUSE/WinFSP or a mounted StudioFS volume.
- Complete an initial copy, then follow published metadata changes and reconcile
  periodically. Add/update files and propagate confirmed deletions to a
  dedicated destination. A source outage or incomplete listing must never
  be interpreted as deletion.
- Stream verified file generations, retry the latest generation if a file
  changes during copying, preserve the previous complete copy until a new
  file is ready, and keep progress across interruption. Do not pause Janitor
  or require snapshot/GC pins. This is an eventually current mirror, not
  a point-in-time snapshot or version-history backup.
- Use [ordinary filesystem paths](backup.md) on local storage or a persistent
  Docker volume. Linux also passed a same-host mounted SMB check with
  attribute loss. Mounted NFS should work on Linux, but is untested.
  Network destinations on macOS and Windows remain unqualified.
  Direct FTP/FTPS/SFTP destinations are deferred.
- Backup observes the published view, not unflushed local state, scratch,
  trash or snapshot history. Backup reads must not inflate tier heat or
  request hot promotion. This mirror is distinct from restoring the
  original metadata/controller and object layout.

### 0.3.6 — Bring Your Own Storage (BYOS)

- Attach an existing external S3-compatible bucket or prefix, including B2,
  as a shared read-only directory in the StudioFS namespace.
  Planned commands: `studiofs byos-connect <path>` and
  `studiofs byos-disconnect <path>`. The attachment becomes visible across
  compatible active clients without remounting.
- Stream external objects directly and cache aligned ranges locally in a
  separate, version-aware cache namespace. Do not upload external data into
  the main StudioFS bucket merely because it was read. Explicitly copying
  a file into a normal StudioFS directory creates an ordinary StudioFS file.
- Protect the attachment and its contents from ordinary writes or removal,
  including deletion through parent directories. Detach is explicit; define
  open-handle behavior and refresh/retry after source version changes.
- Support both metadata backends and Windows, Linux and macOS. Preserve
  ordinary file operations for older supported clients, which must not
  misinterpret or damage external attachments.
- Initial provider is S3-compatible storage; Dropbox, Google Drive and other
  providers are later extensions. External originals are not part of the
  StudioFS hot quota or disaster-recovery mirror.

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
- An experimental LAN read-through S3 cache proxy for verified immutable objects.
  Validate range reads, authentication, encrypted object identity, cleanup, and
  failure behavior before adoption; keep writes and shared metadata independent.

### Possible 0.5.x — studio operations and external access

- Browser access for external collaborators and evaluated WebDAV/SFTP gateways;
  optionally a separate S3-compatible API for logical files. Internal encrypted
  bucket fragments are not a public logical-file API.
- Build on headless published-file access from the planned backup feature,
  preserving namespace and publication semantics across portals and gateways.
- An optional management hub, identity/device provisioning and revocation, and
  fleet health/version visibility. Keep direct self-hosted deployments with S3 and either PostgreSQL or Valkey
  viable; a hub must not become a foreground I/O dependency.
- Full metadata-plus-payload backup/restore drills beyond the planned file mirror,
  direct FTP/FTPS/SFTP backup destinations, storage health and
  provider-dependent cost visibility, and resumable S3 provider migration with
  integrity checks and explicit cutover/rollback gates.

### Possible 0.6+ — performance and scale research

- Benchmark-driven WAN upload concurrency/batching, encrypted range-read
  improvements beyond the implemented baseline, and adaptive RAM/SSD placement.
- Small-object packing only if measurements justify read, encryption, metadata,
  and garbage-collection complexity. This roadmap is not a
  commitment to revive chunk grouping.
- Multi-volume runtime sharing where deployments demonstrate a need; a native
  LAN peer cache only after the simpler proxy experiment establishes value.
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
