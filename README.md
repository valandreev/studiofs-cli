<div align="center">
  <img src="docs/branding/studiofs-logo-final/png/cat_logo.png" alt="StudioFS logo" width="74" />
  <h1 style="margin: 2px 0 0; font-size: 2.5rem; line-height: 0;">StudioFS</h1>
  <p style="margin: 4px 0 0; font-size: 0.95rem; line-height: 1.2; color: #9aa4b2;">cloud native file system for VFX</p>
</div>


StudioFS is an open-source, self-hostable virtual filesystem designed for
computer graphics, animation, VFX, and post-production studios. It lets teams
access and edit heavy source assets (4K, RAW, proxies, geometry, caches)
through a local mount, fetching remote payloads on demand and publishing local
changes in the background.

[StudioFS 0.3.1](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.1)
introduced Doctor and expanded status reporting.
[0.3.2](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.2) added the local dashboard
and a tray indicator for sync across mounts.
With [0.3.3](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.3), use `studiofs status --path`
to check a clip or folder. Close the writer first, then run
`studiofs wait-synced` to wait for publication. Other computers may still
be catching up. See the [status guide](docs/user-guide/en/22-settings-status-and-activity.md#check-a-file-or-folder)
and [upgrade guide](docs/user-guide/en/32-upgrades-and-version-compatibility.md).

Since [0.3.4](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.4), you can use [`studiofs find`](docs/user-guide/en/34-find.md)
to search a running mount by name, size, time or publication state.

[0.3.5](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.5) added
[RustFS tiering](docs/user-guide/en/rustfs-tiering.md) with hot and cold policies
and a soft hot-storage target. A [headless backup worker](docs/backup.md)
mirrors the latest published files to an ordinary directory. It propagates
deletions and keeps no version history.

[0.3.6](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.6) added
[read-only external S3 storage attachments (BYOS)](docs/byos.md). External
originals are not included in StudioFS snapshots or backup mirrors. BYOS-enabled
volumes require 0.3.6+ clients; ordinary volumes keep rolling compatibility.
The repository workspace version is 0.3.7, which is in progress. The
[roadmap](docs/roadmap.md#in-progress-037--performance--resource-efficiency)
tracks its performance and resource-efficiency focus. Ordinary volumes retain
rolling compatibility; BYOS remains limited to BYOS-enabled volumes and 0.3.6+
clients.

- **Mounted access to heavy media**
  Work directly with proxies, 4K, RAW footage, and other large assets from the
  cloud through filesystem reads. Cold reads still depend on network and
  object-storage latency; cached reads use local resources.

- **A shared workspace with eventual convergence**
  Clients exchange ordered metadata changes through PostgreSQL (the default)
  or [Valkey](docs/redis-operations.md), selected per volume. Local edits
  become visible to peers after payload upload, metadata publication, and peer
  replay; clients can temporarily see different versions.

- **Filesystem access for existing tools**
  A StudioFS volume mounts through the operating system's filesystem bridge.
  Applications can use ordinary file paths without a StudioFS-specific plugin;
  compatibility with individual DCC applications requires workload validation.

- **Built with Rust**
  A Rust workspace implements the filesystem core, local cache, replication,
  and platform bridges. Mounted benchmarks measure workload-specific performance.

- **Self-hosted and open**
  StudioFS is open-source and self-hosted, giving you control over your storage,
  metadata, and infrastructure. Platform mount components have their own
  [licenses and installation requirements](docs/legal/platform-distribution.md).

- **Cat logo**
  Because infrastructure is better with a little personality. 🐱



### ⚠️ Caution

> [!WARNING]
> Project is in its early stages. Breaking changes will happen.
> Use with caution.



## User Guide

- [Українська — посібник користувача](docs/user-guide/uk/README.md) · [швидкий старт](docs/user-guide/uk/quick-start.md)
- [English — user guide](docs/user-guide/en/README.md) · [quick start](docs/user-guide/en/quick-start.md)

## What Problem Does StudioFS Solve?

In a classic remote production pipeline, artists often need to download hundreds
of gigabytes of assets, wait for transfers to finish, relink paths manually, and
then upload changed files back to shared storage.

StudioFS is designed to remove that loop:

- **On-demand reads**
  StudioFS can read a file without downloading the whole file first. Fetches
  operate on payload fragments or authenticated frame ranges, and readahead can
  fetch more than the application's requested bytes.

- **Background upload**
  Saves are accepted locally first, so the artist can keep working. StudioFS then
  uploads the new data to S3-compatible storage in the background.

- **Freedom of deployment**
  Run the system on your own infrastructure with an S3-compatible storage
  backend, such as AWS S3, RustFS, or Backblaze B2, plus PostgreSQL or Valkey for shared
  metadata coordination.

- **Remote payload encryption at rest**
  StudioFS encrypts remote payload fragments with XChaCha20-Poly1305 and
  decrypts them on clients. Volume keys are managed automatically in metadata;
  local caches and metadata remain plaintext. This protects the object-storage
  boundary, not a compromised metadata service or workstation. Transport
  encryption is configured separately; see the
  [encryption-at-rest contract](docs/encryption-at-rest-contract.md) and
  [transport contract](docs/transport-encryption-contract.md).

## How It Works

StudioFS combines S3-compatible object storage with local caching and
a shared metadata service.

- **Cloud storage holds the assets**
  Published file payloads are stored as immutable encrypted fragments in
  S3-compatible storage.

- **PostgreSQL or Valkey coordinates the team**
  The selected backend stores shared metadata, orders changes between clients, and helps
  clients discover file additions, deletes, renames, snapshots, and other
  metadata updates.

- **Local cache keeps active work fast**
  StudioFS caches fetched payloads and stages locally written data. Reads may
  fetch complete fragments, use authenticated partial reads, or trigger
  prefetch; cache usage is not limited to the exact bytes requested by an app.

- **Local-first runtime keeps the mount responsive**
  Interactive filesystem operations use local state first. Metadata lives in the
  embedded `redb` database, written data becomes visible locally immediately,
  and background workers upload payloads and replicate metadata through
  the shared backend. Shared file-lock coordination is an explicit exception that may
  require foreground access to that backend.

## Technical Foundation

StudioFS mounts S3-compatible object storage as a local cross-platform drive,
using PostgreSQL or Valkey for shared metadata storage and replication between clients.

It is built around a local-first runtime model:

- foreground filesystem operations work from local state,
- file payloads are stored in immutable S3 objects,
- shared metadata converges through background replication,
- RAM and disk caches reduce repeated remote reads.

## Current Architecture

```
StudioFS workspace
  ├── studiofs              CLI and runtime assembly
  ├── studiofs-meta         local metadata + PostgreSQL or Valkey replication
  ├── studiofs-data         S3 object I/O + object format
  ├── studiofs-backup-ntfs  NTFS operations for headless backup on Windows
  ├── studiofs-cache        local payload backend + upload queue
  ├── studiofs-vfs          filesystem core
  ├── studiofs-bridge       shared platform-neutral bridge helpers
  ├── studiofs-linux-fuse   Linux libfuse3 low-level bridge
  ├── studiofs-macfuse      macOS macFUSE bridge (legacy or opt-in FSKit)
  ├── studiofs-winfsp       Windows bridge
  ├── studiofs-e2e          real mounted E2E runner
  ├── studiofs-scenario     shared scenario model and simulation
  └── studiofs-test-support shared test helpers
```

Key points:

- PostgreSQL is the default shared metadata backend. From 0.2.7 a volume can use a self-hosted Valkey 9.2.1 server instead; the backend is fixed per volume.
- Local metadata lives in `redb`; the shared backend provides bootstrap, checkpoints and ordered replication.
- Writes become readable locally before remote upload/metadata publish fully completes.
- Internals are highly inspired by JuiceFS Community Edition project.

## Features

- S3-compatible data path via Apache OpenDAL
- Local-first metadata path with eventual multi-client convergence
- Local payload backend + upload queue
- Chunk/slice writer buffers, local staging, and recovery of locally persisted state
- Cross-platform mounts: WinFSP on Windows, libfuse3 on Linux, macFUSE on macOS
  (legacy backend by default, opt-in FSKit backend)
- Background upload, janitor, and metadata sync workers
- Shared volume settings: trash retention (`trash-days`), logical byte quota
  (`quota`), and mutable S3 connection settings (`umeta`)
- Snapshot v2 PostgreSQL control plane with retained, version-bounded sources
- Snapshot source replay is thin: serving checkpoints and bounded event ranges
  are retained without replicating a full local snapshot through normal metadata
  state or event payloads

Local acceptance, local durability, and peer visibility are separate boundaries.
Successful `write` makes bytes readable on the writing mount but can leave them
only in memory. Ordinary flush and final release can return before the local
metadata commit. `fsync` drains local state; Durable cache mode syncs payloads
for local crash recovery, while Fast mode does not force payload fsync/dirsync.
None of these operations waits for peer publication. See the
[mounted-IO contract](docs/local-first-rust-contract.md) for the exact
durability and recovery rules.

## Quick Start

Install the platform mount prerequisites first: libfuse3 on Linux, macFUSE on
macOS, or WinFSP on Windows. Minimum versions are in the
[platform requirements](docs/releases.md#install-the-platform-requirements). See [development setup](docs/development.md).

Install these components separately; StudioFS release archives must not bundle
their drivers or shared libraries. In particular, macFUSE must be installed by
the user, without an automatic download or installation by a StudioFS installer.
See the [platform distribution policy](docs/legal/platform-distribution.md)
before redistributing a build; release binaries exclude the experimental
FSKit/MFMount backend.

Then install StudioFS with one command, without Python or administrator rights:

```sh
curl -fsSL https://studiofs.app/install.sh | sh      # macOS (Apple silicon) and Linux
```

```powershell
irm https://studiofs.app/install.ps1 | iex           # Windows x64 and ARM64
```

The installer picks the latest stable release for your platform, checks its
SHA-256 checksum, puts `studiofs` on `PATH` and lists missing prerequisites,
such as the Visual C++ Redistributable on Windows. Install anything it reports
as missing, then open a new terminal and run `studiofs --version`. See
[standalone installer](docs/releases.md#standalone-installer) for details.

Initialize a new volume (Bash example, with local S3-compatible storage and
PostgreSQL already running; replace these development credentials as needed):

```bash
studiofs init myvolume \
  --endpoint http://127.0.0.1:9000 \
  --bucket studiofs-test \
  --access-key studiofs \
  --secret-key studiofs123 \
  --meta postgres://studiofs:studiofs@127.0.0.1:5432
```

Mount it:

```bash
studiofs mount myvolume Z:
studiofs mount myvolume /mnt/studio/myvolume
```

Choose the command for your platform: a drive letter on Windows or a directory
on Linux/macOS. A directory base path that does not end in the volume name has
the volume name appended automatically.

Linux, macOS, and Windows use the shared local-first runtime path for mounts.
Foreground I/O follows normal buffered read/write flow while upload and
file-version publication continue asynchronously in the background.

Attach another client to an existing volume:

```bash
studiofs discover myvolume --meta postgres://studiofs:studiofs@127.0.0.1:5432
studiofs mount myvolume Y:
```

## Commands

| Command | Description |
|---|---|
| `init` | Create a new volume and register it in PostgreSQL or Redis/Valkey |
| `upgrade [--check]` | Check for or install a stable [binary release](docs/releases.md) |
| `mupdate <volume>` | Migrate metadata or manage a feature cutover |
| `discover` | Bootstrap a new client from an existing PostgreSQL- or Redis/Valkey-backed volume |
| `mount` | Mount a volume as a local filesystem |
| `smount` | Mount a Ready snapshot as a read-only filesystem |
| `umount` | Unmount an active mountpoint |
| `doctor` | Check the local client, driver, storage and synchronization health |
| `dashboard` | Open the read-only local dashboard |
| `status` | Show volume status or check a mounted file or directory with `--path` |
| `wait-synced` | Wait for a mounted path’s captured changes to reach shared storage |
| [`find`](docs/user-guide/en/34-find.md) | Search the live mount and stream matching paths (since v0.3.4) |
| [`tier`](docs/user-guide/en/rustfs-tiering.md) | Configure RustFS tiering and manage hot and cold placement |
| [`backup`](docs/backup.md) | Mirror current published files to a dedicated directory without mounting the volume |
| `settings` | Show or update persistent client settings and runtime tuning |
| `trash-days` | Show or change the shared trash retention period in whole days |
| `quota` | Show or change the shared logical byte quota (`unlimited` removes it) |
| `umeta` | Update mutable shared S3 volume settings (endpoint, bucket, credentials, region, trash days) |
| `snapshot` | Create, list, inspect, delete, and schedule whole-volume snapshots |
| `janitor` | Delete unreferenced remote objects in bounded, resumable cycles; `--dry-run` only reports candidates |
| `fsck` | Check and optionally repair dangling entries, orphan inodes, link counts, and pending/deferred state |
| `dump` | Export a volume's shared metadata (PostgreSQL or Redis/Valkey) to a portable dump |
| `load` | Import a metadata dump into PostgreSQL or Redis/Valkey |
| `perf` | Watch live runtime stats from a mounted StudioFS volume |
| `bench` | Run the fixed public mounted filesystem benchmark |
| `devbench` | Run a configurable developer mounted filesystem benchmark |
| `test` | Collect a mounted write-path test report |
| `destroy` | Permanently remove local metadata and remote data/metadata; `--local` keeps remote state |

`dump` and `load` move a volume's metadata to a new metadata server, including
between PostgreSQL and Redis/Valkey in either direction; the S3 payloads stay
where they are:

1. Unmount the volume on every client, so no session is live and every local
   change is published, then stop its Janitor and scheduled jobs. Only the
   operator running the export keeps access to the old metadata server.
2. Run `studiofs dump <volume> --path-to-dump <file>`.
3. Close the old volume to everyone, the operator included (stop or firewall
   the old metadata server, revoke its credentials), and keep it closed. Any
   change after the dump would be missing from the new volume, and both
   backends reference the same S3 objects, so any write, Janitor run or admin
   command on the old volume can corrupt or delete the new one's data.
4. Run `studiofs load --path-to-dump <file> --meta <new server>`. The URL
   scheme (`postgres://`, `redis://`, `rediss://`) selects the backend.
5. On each client, run `studiofs destroy <volume> --local` to drop the local
   copy bound to the old server, then `studiofs discover <volume> --meta <new server>`.

Never retire the old volume with a full `studiofs destroy`: it deletes the
shared `<volume>/objects/` payloads the new volume uses. `destroy --local` is
only for re-binding clients.

The dump does not carry Snapshot v2 state, object reachability accounting, or
the payload upload/deletion ledger. `dump` refuses a volume with Snapshot v2
entries unless `--allow-snapshots` is given; then keep the new server's Janitor
stopped while the old server's snapshots still pin S3 objects. `load` therefore refuses a target that
already has any of these rows for the dumped volume UUID, including completed
upload rows, and names the blocking tables. Load into a new, empty metadata
database. `destroy` permanently deletes the volume, including its S3 payloads,
so a metadata dump cannot recover a destroyed volume.

Run `studiofs --help` or `studiofs <command> --help` for full usage.

CLI size options such as `--cache-size` and `--read-buffer`, and the `quota`
limit, accept `B`, `KB`, `MB`, `GB`, `TB`, `PB`, `EB` suffixes (or the
single-letter `K`, `M`, `G`, `T`, `P`, `E` forms) in binary units
(`1KB = 1K = 1024B`) and fractional values such as `1.5GB`. The shared parser truncates fractional bytes;
`--read-buffer` then rounds up to whole MiB. The same size syntax applies to
these mount environment overrides: `STUDIOFS_WRITER_PAGE_SIZE_BYTES`,
`STUDIOFS_XATTR_MAX_BYTES`, `STUDIOFS_DENTRY_CACHE_BYTES`,
`STUDIOFS_PATH_SHORTCUT_CACHE_BYTES`, and `STUDIOFS_ATTR_READ_CACHE_BYTES`.
Other byte-count variables, including PostgreSQL sync/checkpoint limits, may
require integer bytes; see [configuration](docs/configuration.md).

Benchmark and statistics tooling uses the mounted filesystem path. Use
`studiofs perf` for live runtime counters, `studiofs bench` for the fixed public
mounted benchmark, and `studiofs devbench` when you need configurable developer
workload flags. See
[`docs/perf/benchmark-methodology.md`](docs/perf/benchmark-methodology.md) for
the comparison methodology and known limits.

## Development

Build (Rust 1.95 or newer; see the platform dependencies in
[development setup](docs/development.md)):

```bash
cargo build --release
```

Checks:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -W missing-docs
cargo clippy --workspace --all-targets -- -D warnings
cargo check --workspace
```

Workspace lint policy is inherited from the root `[workspace.lints]` tables.
Member crates opt in with `[lints] workspace = true`; keep new shared lints
low-noise and stage broad hygiene migrations separately.

Workspace tests (excluding ignored tests; some tests require local services):

```bash
cargo test --workspace --all-targets -- --nocapture
```

The [Linux CI workflow](.github/workflows/linux.yml) runs automatically on
pull requests and `main` pushes; hosted macOS/Windows verification is
manually triggered. The focused
[payload-read regression workflow](.github/workflows/payload-read-regression.yml)
also runs automatically on matching pull requests. See
[`.github/workflows/rust.yml`](.github/workflows/rust.yml),
[`docs/development.md`](docs/development.md), and
[`docs/contributing.md`](docs/contributing.md) for the full verification
matrix (Quality Gates, Linux, macOS, Windows) and the contributor rules for
platform-specific changes. macOS and Windows jobs include explicit named steps
for their backend crates (`studiofs-macfuse` on macOS, `studiofs-winfsp` on
Windows) so regressions in platform-specific code are immediately attributable
in the CI log. Linux mounts use the `studiofs-linux-fuse` libfuse3 low-level
bridge. Mounted E2E targets run manually on Ubuntu via
[`linux-e2e.yml`](.github/workflows/linux-e2e.yml); the Rocky lane runs workspace tests.

Infra-heavy ignored suite. The ignored tests need PostgreSQL, Valkey and
RustFS, plain and TLS. Run them on the local test backend: it needs Docker
Compose and Python 3 and works on Windows, Linux and macOS. The script starts
the services from scratch and writes their endpoints into `.env`; `down` stops
them and keeps the data. See
[Local test backend](docs/tests.md#local-test-backend):

```bash
python tools/local-backend.py        # wipe old data, start the services, update .env
python tools/local-backend.py down   # stop the containers, keep the data
```

Then run the suite:

```bash
cargo test --workspace --all-targets -- --ignored --nocapture --test-threads=1
```

Repeat the mounted `scenarios` and `valkey` steps without running the forward
or crash matrices. The gate builds once and stops after the first failed
iteration. Add `--cleanup` to delete passed sandboxes before the next iteration.

```bash
python3 tools/release/e2e_gate.py --scenarios-only --repeat 10 --cleanup
```

Every StudioFS release starting with 0.2.5 passes the release E2E gate on
Windows/WinFSP, Linux/FUSE and macOS/macFUSE before it is published. The gate
runs on each platform from a clean commit. It includes the forward and crash
matrices. For 0.3 patches, it verifies upgrades from 0.3.0 and the previous
stable patch on PostgreSQL and Valkey.

```bash
python3 tools/release/e2e_gate.py
```

It needs Cargo, Python 3.11+, Docker Compose, the native mount driver and an
authenticated `gh` CLI. On Windows, run `python` instead of `python3`. The
summary lands in `target/e2e-runs/<prefix>-summary.json`. See
[Mounted release gate](docs/tests.md#mounted-release-gate) for steps and reruns.

The E2E runner starts `docker/compose.e2e.yml` by default. The compose stack
contains PostgreSQL 18, RustFS, and a Toxiproxy placeholder, waits for healthy
required services, writes Docker logs under `artifacts/docker/`, and tears down
containers, networks, and volumes during cleanup. Use `--port-range <start-end>`
to choose deterministic host ports, or `--infra disabled` for runner self-tests
that must not start Docker.

Local development and infra-backed tests use RustFS as the default
S3-compatible backend together with PostgreSQL.

Local setup usually starts with:

```bash
cp .env.example .env
```

Useful test/runtime variables include:

- `STUDIOFS_S3_ENDPOINT`
- `STUDIOFS_S3_ACCESS_KEY`
- `STUDIOFS_S3_SECRET_KEY`
- `STUDIOFS_S3_BUCKET`
- `STUDIOFS_TEST_PG_DSN`

## Documentation

### User documentation

The practical user manual lives separately in [docs/user-guide/](docs/user-guide/README.md):
[Українська](docs/user-guide/uk/README.md) · [English](docs/user-guide/en/README.md).
Quick start: [Українська](docs/user-guide/uk/quick-start.md) · [English](docs/user-guide/en/quick-start.md).
Valkey instead of PostgreSQL: [Українська](docs/user-guide/uk/33-valkey-a-metadata-server-without-postgresql.md) · [English](docs/user-guide/en/33-valkey-a-metadata-server-without-postgresql.md); operators: [docs/redis-operations.md](docs/redis-operations.md).

### Technical contracts and developer reference

The existing materials below describe implementation contracts, architecture,
configuration reference, and development workflows. They are separate from the
user manual; their existing paths remain stable:

- [docs/roadmap.md](docs/roadmap.md) - future development plans
- [docs/examples.md](docs/examples.md) - usage variants and examples
- [docs/architecture.md](docs/architecture.md) - current system design and data flow
- [docs/local-first-rust-contract.md](docs/local-first-rust-contract.md) - canonical mounted-IO and local durability contract
- [docs/configuration.md](docs/configuration.md) - CLI commands, flags, env vars
- [docs/tray.md](docs/tray.md) - tray colors, remote synchronization and shutdown status
- [docs/development.md](docs/development.md) - local setup, build, and test workflow
- [docs/contributing.md](docs/contributing.md) - verification matrix, CI ownership, platform-specific code rules
- [docs/tests.md](docs/tests.md) - test matrix and infra expectations
- [docs/filesystem-testing-overview.md](docs/filesystem-testing-overview.md) - friendly overview of the real filesystem testing approach
- [docs/e2e-runner-contract.md](docs/e2e-runner-contract.md) - real mounted E2E runner contract, artifacts, reports, preflight, and cleanup rules
- [docs/metadata.md](docs/metadata.md) - local `redb` + PostgreSQL metadata model
- [docs/pg-sync-contract.md](docs/pg-sync-contract.md) - canonical PostgreSQL bootstrap, catch-up, lifecycle, and authority contract
- [docs/cache.md](docs/cache.md) - local cache backend, staged writeback, and upload flow
- [docs/vfs.md](docs/vfs.md) - filesystem runtime behavior
- [docs/data-layer.md](docs/data-layer.md) - S3 object I/O and format details
- [docs/encryption-at-rest-contract.md](docs/encryption-at-rest-contract.md) - remote payload encryption and plaintext local boundaries
- [docs/transport-encryption-contract.md](docs/transport-encryption-contract.md) - S3 and PostgreSQL transport policy
- [docs/platform-bridges.md](docs/platform-bridges.md) - WinFSP and FUSE integration
- [docs/legal/platform-distribution.md](docs/legal/platform-distribution.md) - WinFsp, libfuse3, and macFUSE distribution terms

## Support StudioFS

StudioFS is a free, open-source project developed and maintained in my spare time.

If StudioFS has been useful to you, consider supporting its continued development with a small, one-time donation.

**[Support StudioFS — Make a Donation](https://send.monobank.ua/jar/4S6k1iwV4d)**

Donations are entirely optional, and StudioFS will always remain free and open source.

Thank you for your support!

## Credits and Inspiration

StudioFS is heavily inspired by the design choices of
[JuiceFS Community Edition](https://github.com/juicedata/juicefs), especially
its metadata/data separation model and distributed filesystem architecture.

We appreciate the JuiceFS team's contributions to the open-source storage
community and their thoughtful work on practical distributed storage systems.
JuiceFS has served as an important technical reference point for StudioFS.

## License

StudioFS is licensed under the **GNU General Public License, version 3 only**
(`GPL-3.0-only`). The complete, unmodified license is in [LICENSE](LICENSE).

You may run and modify StudioFS for personal or commercial productions,
including paid studio work. Private use and modifications within your
organization do not require publishing source code. Simply storing or
processing your own media, assets, or other data with StudioFS does not license
those files under the GPL.

Redistributing StudioFS, including modified builds or paid copies, carries GPL
obligations: retain license and copyright notices, identify modifications, and
provide recipients the corresponding source and build material as required by
the license. Charging for copies is permitted. For example, binary downloads can
satisfy this by offering equivalent access to the corresponding source at no
further charge, with clear directions from the download location (GPLv3
section 6(d)); section 6 also lists other methods. See the
[GNU GPL FAQ](https://www.gnu.org/licenses/gpl-faq.en.html) for explanations of
private use, commercial distribution, and program output.

Third-party code, assets, and native components retain their own license and
attribution requirements; this declaration does not relicense them. Consult the
[dependency audit](docs/legal/rust-dependency-audit.md),
[platform terms and required notices](docs/legal/platform-distribution.md#required-notices),
and [contribution guidance](docs/contributing.md#licensing-and-provenance).
The complete third-party notice artifact is tracked separately and remains
required before release.

The [source and asset provenance audit](docs/legal/source-provenance.md)
records evidence and unresolved publication gates for the planned public release;
adding the license does not clear those gates.
