# Development

## Stack

- Rust 2024 workspace
- Metadata: local `redb` + PostgreSQL background sync (`PgMetaEngine`)
- Data I/O: OpenDAL (S3-compatible)
- Cache: RAM + disk + runtime upload queue
- Bridges: WinFSP (Windows), macFUSE (macOS), libfuse3 low-level FUSE (Linux).

## Project Structure

```
studiofs-cli/
  ├── crates/
  │   ├── studiofs/           # CLI
  │   ├── studiofs-meta/      # metadata engines
  │   ├── studiofs-data/      # S3 object I/O
  │   ├── studiofs-cache/     # L1/L2 cache
  │   ├── studiofs-vfs/       # filesystem core
  │   ├── studiofs-macfuse/   # macOS low-level + experimental FSKit bridge
  │   ├── studiofs-linux-fuse/# Linux libfuse3 low-level bridge
  │   ├── studiofs-winfsp/    # Windows bridge
  │   └── studiofs-e2e/       # real mounted E2E runner
  └── docs/
```

## Local Setup

```bash
cp .env.example .env
```

Recommended `.env` values:
- `STUDIOFS_S3_ENDPOINT`
- `STUDIOFS_S3_ACCESS_KEY`
- `STUDIOFS_S3_SECRET_KEY`
- `STUDIOFS_S3_BUCKET`
- `STUDIOFS_TEST_PG_DSN`

`.env` is gitignored and must not be committed.

Local development and infra-backed testing use RustFS as the default
S3-compatible backend.

## Build

```bash
cargo build --release
```

### Binary version

The workspace package version in `Cargo.toml` is the manually maintained base
version. A binary built from a local checkout reports `BASE-dev.N (SHORT_SHA)`, where `N`
counts first-parent commits since the commit that last changed the workspace
package version; that version-change commit is count zero. A clean checkout at
an exact matching `vBASE` release tag reports `BASE`. Dirty checkouts include a
`-dirty` marker for changes to tracked files, for example
`0.2.2-dev.17-dirty (a1b2c3d4)`. On development branches, the counter follows
that checkout's first-parent history; compare counters within the same base
version and branch history.

Calculating the development counter requires complete Git history and tags.
When that history is unavailable, the binary falls back to `BASE-dev.unknown`
(with a short commit SHA when available); it does not guess the counter.
GitHub Actions jobs that compile `studiofs` fetch full history and tags for this
reason.

On macOS, `crates/studiofs-macfuse` requires real macFUSE headers for Cargo
builds and tests. The experimental FSKit path links `MFMount.framework` when it
is installed; otherwise the legacy bridge remains available and selecting FSKit
returns an unsupported-backend error. Set `STUDIOFS_MFMOUNT_FRAMEWORK_DIR` to
the framework parent directory when the installation is outside the default
macFUSE location. The C shim includes an editor-only compatibility header so
workspace diagnostics stay usable when `fuse_lowlevel.h` is absent, but the
actual legacy build still requires headers discoverable via `pkg-config fuse` or
standard Homebrew include locations.

## Checks

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo check --workspace
```

The workspace lint baseline is defined once in the root `Cargo.toml` under
`[workspace.lints]`. Member crates inherit it explicitly with:

```toml
[lints]
workspace = true
```

Keep new lint policy staged and low-noise. Prefer focused Clippy or check runs
for the touched crates during local work; on Windows, use a task-specific
`--target-dir` when the default `target/` directory is locked by another
process.

## CI Matrix

Linux verification is defined in `.github/workflows/linux.yml` and runs
automatically on pull requests and `main` pushes. `.github/workflows/rust.yml`
holds the hosted macOS and Windows verification; its broad platform jobs are
manual-only. The focused
GitHub Actions workflow `.github/workflows/payload-read-regression.yml` runs
automatically on PRs touching the cache crate, test-support crate, workspace
manifest/lockfile, or that workflow, and also supports manual dispatch.

| Job | Runner | Purpose |
|-----|--------|---------|
| **Quality Gates** | `ubuntu-24.04` | `cargo fmt`, clippy (workspace + all-features), `cargo doc`, and `cargo audit` |
| **License compliance** | `ubuntu-24.04` | Dependency license policy, notice generator self-check, downloadable review bundle, and post-publication release evidence check |
| **Ubuntu Linux** | `ubuntu-24.04` | Workspace tests, local-first VFS checks, S3/PostgreSQL service-backed tests, one mounted Valkey scenario, and manual mounted libfuse3 E2E (`linux-e2e.yml`) |
| **Rocky Linux** | `rockylinux:9` container | Workspace tests; mounted libfuse3 release validation is required on Rocky 9.4+ |
| **macOS** | `macos-26` | Clippy + tests for macOS-owned crates |
| **Windows** | `windows-latest` | Clippy + tests — explicit `studiofs-winfsp` unit step (exercises `cfg(windows)` code paths) |
| **Payload read regression** | `windows-latest`, `macos-26` | Automatic Windows read-advice regression and cache Clippy; macOS concurrency regression and public unbuffered-read API test; commands in [tests.md](tests.md#payload-read-regression-gate) |
| **Windows installer** | `windows-2025` | The [installer workflow](../.github/workflows/windows-installer.yml) runs on installer changes or manual dispatch. It exercises PowerShell with a local x64 ZIP fixture and WinFsp, without a mount. |

macOS and Windows jobs include named steps for backend-specific crates so
regressions in `studiofs-macfuse` or `studiofs-winfsp` are immediately
attributable in the CI job log rather than buried inside the broad workspace
run. Linux links the system libfuse3 development package and exercises
`studiofs-linux-fuse` in the workspace tests.

Hosted macOS and Windows Actions and the Linux mounted E2E workflow can be
started from the GitHub Actions UI, or with
`gh workflow run linux-e2e.yml -f target=smoke|full`. The E2E run uploads
`target/e2e-runs/` as a workflow artifact.

The hosted Linux real mounted E2E targets fail preflight when `/dev/fuse` is
unavailable. That is an infrastructure failure, not a test skip.

The license compliance workflow pins `cargo-deny` 0.20.2 and checks the full
locked workspace dependency graph. It also runs the third-party notice
generator's self-test and license-policy negative probe before generating the
review bundle under `target/license-compliance/`, and publishes that review
bundle as a CI artifact on relevant pull requests. Before publishing,
run the generator locally with `--release`; it fails while release notice
evidence remains unresolved. The `release: published` workflow run checks the
already-published release and uploads its bundle when the evidence gate passes;
it cannot hold publication. See the
[license compliance release contract](legal/license-compliance.md).

## Tests

Fast suite:
```bash
cargo test --workspace --all-targets -- --nocapture
```

Infra-heavy ignored suite:
```bash
cargo test --workspace --all-targets -- --ignored --nocapture --test-threads=1
```

On Windows/PowerShell, clear proxy env before infra tests when RustFS/S3 and PostgreSQL are
directly reachable in LAN/VPN:

```powershell
Remove-Item Env:HTTP_PROXY,Env:HTTPS_PROXY,Env:ALL_PROXY -ErrorAction SilentlyContinue
$env:NO_PROXY='localhost,127.0.0.1,::1'
```

Targeted:
```bash
cargo test -p studiofs-meta pg_engine::tests:: --lib -- --ignored --test-threads=1 --nocapture --skip checkpoint_scalability
cargo test -p studiofs --bin studiofs cli:: -- --ignored --test-threads=1 --nocapture
cargo test -p studiofs-vfs --test vfs_test -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-data --test integration_test -- --ignored --nocapture
cargo test -p studiofs-e2e --test runner_contract
cargo test -p studiofs-e2e --test compose_infra
```

## Multi-Client Dev Flow

1. Client A:
```bash
export STUDIOFS_CLIENT_ROOT=/tmp/studiofs-client-a
studiofs init <name> ... --meta <postgres-server-dsn>
studiofs mount <name> <mount-point>
```

2. Client B/C/...:
```bash
export STUDIOFS_CLIENT_ROOT=/tmp/studiofs-client-b
studiofs discover <name> --meta <postgres-server-dsn>
studiofs mount <name> <mount-point>
```

Use a different `STUDIOFS_CLIENT_ROOT` for each local client on the same host so
their `redb` metadata databases, mount records, logs, and default cache roots do
not overlap.

Volume names are single directory names. Spaces within names and Unicode are
preserved verbatim. CLI metadata paths reject empty names, names exceeding 255
UTF-8 bytes, `.` and `..`, `/`, `\`, `:`, control characters, and trailing dots
or spaces on every platform; the latter can alias other directories on Windows.
Names are rejected rather than normalized. Host filesystem restrictions also
apply, including Windows reserved device names such as `CON` and `NUL` and
component length limits for the derived `<name>.db` filename.

Snapshot recovery names the PostgreSQL-backed volume explicitly. After a
manual snapshot reaches `Ready`, mount its immutable view with the explicit
read-only command:

```bash
studiofs snapshot <volume-name> create --ttl 7d
studiofs snapshot <volume-name> list
studiofs smount <volume-name> <snapshot-id> <mount-point>
studiofs umount <mount-point>
```

Local-only scratch-layer management works both through the mounted control API
and offline against the volume's local `redb` database:

```bash
studiofs status <volume-name>
studiofs fsck <volume-name> [--repair] [--cache-dir <dir>]
studiofs scratch list [path] [--orphaned] [--volume <volume-name>]
studiofs scratch clean [--older-than <duration>] [path] [--volume <volume-name>]
studiofs scratch promote <path> [--volume <volume-name>]
studiofs scratch restore <orphan> [--to <path>] [--volume <volume-name>]
```

External attachments are managed through a live mount. They are unreleased, see
[External attachments](byos.md):

```bash
studiofs byos-connect <mounted-path> --endpoint <origin> --bucket <name>
studiofs byos-disconnect <mounted-path>
```

The CLI claimant uses the shared Snapshot v2 materializer and leaves the
durable job available for takeover by a mounted client if the process exits.

The `studiofs-e2e` crate provides a reusable multi-client process controller
for mounted scenarios. It prepares `client-a` through `client-d` style layouts
under `target/e2e-runs/<run-id>/artifacts/clients/`, runs `init` for the first
client, runs `discover` for peers, mounts each client with a separate
`STUDIOFS_CLIENT_ROOT` and `--cache-dir`, captures per-client stdout/stderr and
tracing logs, and owns graceful unmount, forced kill, and restart/remount
lifecycle transitions.

## Profiling

To profile a Linux mount with `perf`, including building `perf` for a WSL2
kernel and a symbolized `studiofs` binary, follow
[Profiling a Linux Mount With `perf`](perf/linux-perf-profiling.md).

## Related Docs

- [Contributing](contributing.md) — contribution rules
- [Architecture Overview](architecture.md)
- [Metadata Engine](metadata.md)
- [Configuration Reference](configuration.md)
- [Tests Guide](tests.md)
- [Cache System](cache.md)
- [VFS Layer](vfs.md)
