# StudioFS release downloads and builds

Published releases are
[v0.3.0](https://github.com/valandreev/studiofs-cli/releases/tag/v0.3.0)
(19 assets, published 2026-12-17),
[v0.2.8](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.8)
(19 assets, published 2026-12-14),
[v0.2.7](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.7)
(19 assets, published 2026-12-13),
[v0.2.6](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.6)
(19 assets, published 2026-12-04),
[v0.2.5](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.5)
(19 assets, published 2026-11-29),
[v0.2.4](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.4)
(19 assets, published 2026-11-25),
[v0.2.3](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.3)
(19 assets, published 2026-11-19),
[v0.2.2](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.2)
(19 assets, published 2026-11-12),
[v0.2.1](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.1)
(19 assets, published 2026-11-08), and
[v0.2.0](https://github.com/valandreev/studiofs-cli/releases/tag/v0.2.0).
The table below describes the published v0.3.0 packages. See the Linux changes below for 0.3.1.

StudioFS 0.3.0 targets these five native platforms. The Windows ARM64 and Linux
ARM64 packages are experimental and were not tested on ARM64 computers.

| Download suffix from v0.2.3 | Suffix up to v0.2.2 | Rust target triple | System | GitHub builder |
| --- | --- | --- | --- | --- |
| `x86_64-pc-windows.zip` | `x86_64-pc-windows-msvc.zip` | `x86_64-pc-windows-msvc` | Windows x86-64 | `windows-2025` |
| `aarch64-pc-windows.zip` | `aarch64-pc-windows-msvc.zip` | `aarch64-pc-windows-msvc` | Windows ARM64 | `windows-11-arm` |
| `x86_64-linux-gnu.tar.gz` | `x86_64-unknown-linux-gnu.tar.gz` | `x86_64-unknown-linux-gnu` | Linux x86-64 | `ubuntu-24.04` |
| `aarch64-linux-gnu.tar.gz` | `aarch64-unknown-linux-gnu.tar.gz` | `aarch64-unknown-linux-gnu` | Linux ARM64 | `ubuntu-24.04-arm` |
| `aarch64-apple-darwin.tar.gz` | `aarch64-apple-darwin.tar.gz` | `aarch64-apple-darwin` | macOS Apple Silicon | `macos-26` |

Releases up to v0.2.2 name archives `studiofs-<version>-<full target triple>`.
Starting with v0.2.3, `tools/release/package.py`
drops the redundant `-msvc` suffix and `-unknown-` vendor part from archive and
folder names; `BUILD-INFO.json` still records the full target triple.

Download the archive for your machine from
[GitHub Releases](https://github.com/valandreev/studiofs-cli/releases), verify
its `.sha256` file, and extract it. Archives include the executable, GPLv3
`LICENSE`, `THIRD-PARTY-NOTICES.txt`, dependency inventory, this installation
guide, `PLATFORM-DISTRIBUTION.md`, and `BUILD-INFO.json`.

`BUILD-INFO.json` records the source commit, version, target, Rust compiler,
build command, executable hash and lockfile hash. These builds use default
features and release optimization. They are unsigned; macOS notarization and
Windows code signing are not provided by this workflow. Linux 0.3.0 builds use
Ubuntu 24.04's system libraries and are not portable to every older distribution
or to musl/Alpine Linux. They require `libfuse3.so.3` and do not support systems
that ship only `libfuse3.so.4`, such as Ubuntu 26.04. No 32-bit x86 or Intel macOS package is produced.

The macOS 26 runner builds and tests with `MACOSX_DEPLOYMENT_TARGET=15.0`.
Before packaging, the release job checks the arm64 slice, macOS 15.0 minimum
and macFUSE linkage and rejects a dependency on MFMount.

## Standalone installer

New users install the CLI with one command and no Python, Rust or administrator rights:

```sh
curl -fsSL https://studiofs.app/install.sh | sh      # macOS (Apple silicon) and Linux
```

```powershell
irm https://studiofs.app/install.ps1 | iex           # Windows x64 and ARM64
```

The scripts live in `site/install.sh` and `site/install.ps1` and are deployed with the website
(`.github/workflows/deploy-site.yml`); `site/_headers` serves them as text. They always install
the latest stable release, resolved through the GitHub `releases/latest` redirect, so a newly
published release is picked up without changing the scripts. Each script:

1. never replaces an existing `studiofs` (standard folder or `PATH`): it only adds a missing PATH entry for the standard folder and
   tells the user to run `studiofs upgrade`;
2. selects the package for the OS and native architecture (Apple silicon is detected under
   Rosetta, ARM64 Windows under x64 emulation). On Linux, `libfuse3.so.4` selects the `-fuse4`
   package and `libfuse3.so.3` the regular one. Without libfuse3, or with glibc below the
   package minimum, it stops before downloading;
3. downloads the archive and its `.sha256` sidecar, compares them and moves the binary into
   `~/.local/bin` or `%LOCALAPPDATA%\Programs\StudioFS`;
4. adds that folder to `PATH` (the shell profile, or the user `Path` in `HKCU\Environment`);
5. lists missing components without blocking, using the
   [platform requirements](#install-the-platform-requirements) below.

The checksum detects a damaged download, not a compromised release. Releases are unsigned.

### Installer checks

```sh
python3 -B -m unittest tools.site.test_install_sh -v    # hermetic, macOS or Linux
python3 -B -m unittest tools.site.test_platform_requirements  # same minimums in installers, docs and Doctor
shellcheck -s sh site/install.sh
python -B -m unittest tools.site.test_install_ps1 -v     # Windows only; changes and restores HKCU Path
```

Both test modules serve a fake release from a local HTTP server through the test-only
`STUDIOFS_INSTALL_RELEASES` base URL. CI runs the shell tests in `linux.yml` and the PowerShell
tests in `windows-installer.yml` (Windows PowerShell 5.1 and PowerShell 7). Before announcing a
release, run the published one-liner once on a clean machine or container for each platform.

## Linux packages from 0.3.1

**First update from a source build of 0.3.0 on Ubuntu 26.04 (ABI 4).**
Skip `studiofs upgrade` this once. The old updater selects the ABI 3 archive
even on an ABI 4-only system. Unmount first. Rename the old executable so `studiofs` no longer finds it, then run the
standalone installer, which selects the ABI 4 package, or manually install
the verified ABI 4 archive for your architecture. Confirm
the installed hash and `studiofs --version` before resuming normal updates.

**Ubuntu 24.04 breaking change — before upgrading.** A previous binary may
mount with `STUDIOFS_LINUX_FUSE_WORKER_THREADS` set. The Rocky-built ABI 3
package rejects that override at mount time even if `--version` succeeds.
Unset it in the launch environment only if limiting idle workers alone is
acceptable. Peak memory use can rise. If you need a hard worker cap, keep
the working binary or build locally with libfuse headers ≥ 3.12.

Check `uname -m` (x86_64 or aarch64), `getconf GNU_LIBC_VERSION` and
`ldconfig -p | grep libfuse3`. Use the distribution default only for a
fresh installation.

For upgrades, run `readelf -dW /path/to/studiofs` (from `binutils`) with
the actual path of the working executable. Match its ELF `NEEDED` entry
(`libfuse3.so.3` or `libfuse3.so.4`) even if both libraries are installed.
Stop if the dependency is missing or ambiguous.

| System | Suffix | System requirements |
| --- | --- | --- |
| Rocky Linux 9.4+ (9.x), Ubuntu 24.04 | `-linux-gnu.tar.gz` | `libfuse3.so.3`, FUSE ≥ 3.10.2, glibc ≥ 2.34 |
| Ubuntu 26.04 | `-linux-gnu-fuse4.tar.gz` | `libfuse3.so.4`, FUSE ≥ 3.18.2, glibc ≥ 2.43 |

If the loader reports missing
`FUSE_*`, `GLIBC_*` or library errors, check the archive and install the
distribution's FUSE packages. Never symlink between ABIs. If verification
fails, keep the existing binary and download the matching files again.

Before replacing a working copy, verify the official archive with
`sha256sum -c <archive>.sha256`. Extract to an empty directory. Compare
`BUILD-INFO.json` (version, target and Linux requirements) with the selected
release and `sha256sum ./studiofs` with `binary_sha256`. Run
`LD_BIND_NOW=1 ./studiofs --version` and `./studiofs --help` there first.
Stop on any error. Install binutils for the updater's `readelf` checks.

## Update the installed binary

Starting with 0.3.0, run `studiofs upgrade --check` to compare this executable
with the newest stable GitHub release. It downloads release metadata only.
Run `studiofs upgrade` to install a newer version in the same directory.
Drafts, prereleases and downgrades are skipped. Unmount volumes using this
executable first. The updater never stops mounts or requests elevation.
If the directory is protected, use your normal installation procedure.

The updater selects `studiofs-<version>-<suffix>` using the Linux ABI table or the other platform suffixes above
for Windows x64 or ARM64, GNU/Linux x64 or ARM64, and Apple Silicon.
Intel macOS, musl Linux, 32-bit builds and other targets have no package.
It checks the archive against the same release's `.sha256` file and checks
the executable name, version, target and binary hash against `BUILD-INFO.json`.
These checks rely on the official GitHub release. Packages are unsigned.

Only the executable changes. Drivers, configuration, caches, volumes and other
clients stay untouched. A single same-directory rename replaces the executable.
Windows first creates a hard link named
`studiofs.exe.studiofs-update-<target-version>.old`. If the filesystem cannot
create that link or replace a running application, use a manual installation.
An interruption leaves `studiofs.exe` runnable. Check `studiofs --version`.
If it still reports the previous version, confirm with `fsutil hardlink list studiofs.exe`
that the backup links to that same file, then remove only the backup link
before retrying. If the new version is installed, its next normal command
cleans up the backup.

Use `studiofs mupdate <volume> --dry-run` to preview metadata changes and
`studiofs mupdate <volume>` to apply them after following the
[backup and cutover checklist](user-guide/en/32-upgrades-and-version-compatibility.md).
The old 0.2.x syntax `studiofs upgrade <volume>` exits with guidance on 0.3.0
and later, before contacting GitHub or opening the volume.

## Install the platform requirements

This table is the reference for the installers, `studiofs doctor` and the user guides.
The last column names the file that owns each value.

| Requirement | Minimum | Installer | `studiofs doctor` | Owner |
| --- | --- | --- | --- | --- |
| Windows | Windows 11, x64 or ARM64 (experimental package) | checks the processor only | not checked | this table |
| macOS | macOS 15, Apple silicon | checks the processor only | not checked | this table |
| Linux | Rocky Linux 9.4+ (9.x), Ubuntu 24.04 or 26.04, x86_64 or ARM64 | checks the processor, FUSE and glibc, not the distribution | not checked | this table |
| WinFsp | WinFsp 2026 (DLL version 2.2) or a later 2.x release | reports | 2.1 warns, older fails | `tools/release/platform-requirements.json` |
| macFUSE | macFUSE 5.5 or a later 5.x release | reports | older warns (legacy backend only) | `tools/release/platform-requirements.json` |
| FUSE 3 | 3.10.2 with `libfuse3.so.3`, 3.18.2 with `libfuse3.so.4` | reports, from `fusermount3` | older warns, from the loaded library; below 3.2 fails | `tools/release/linux-packages.json` |
| glibc | 2.34 for the regular package, 2.43 for `-fuse4` | stops | cannot check: StudioFS does not start without it | `tools/release/linux-packages.json` |
| Visual C++ runtime | Microsoft Visual C++ v14 Redistributable for the same architecture, current version | reports if absent, does not check its version | cannot check: `studiofs.exe` does not start without it | this table |
| binutils | any version that provides `/usr/bin/readelf` | reports | not checked; only `studiofs upgrade` needs it | `crates/studiofs/src/cli/upgrade/package/linux.rs` |

The installers report unverified major versions (WinFsp 3.x, macFUSE 6.x, FUSE 4.x).
`studiofs doctor` returns `unknown` when it encounters one. On macOS the installer
checks the default legacy macFUSE requirements. Doctor skips the macFUSE version
check for the experimental FSKit backend.

The FUSE and macFUSE checks compare numeric versions. They can treat a prerelease
such as `3.10.2-rc1` the same as `3.10.2`, just as they accept distribution revisions
such as `3.10.2-1`. WinFsp 2026 betas also report DLL version 2.2. Use final releases.

The Windows installer reads the first WinFsp DLL candidate on disk, checking beside
`studiofs.exe` before the standard installation directories. This does not establish
which DLL will load. Doctor checks the file version of the DLL StudioFS actually loaded.

These are version checks. They do not prove that the kernel driver is approved or that a
volume mounts. Mounted results per system are in [tests.md](tests.md). Mounts have been
verified on Windows 11, Ubuntu 24.04 and 26.04, and macOS 26 and 27. ARM64 Windows and Linux
packages are built and started in release checks, but mounts were not verified on ARM64
computers. Source builds accept libfuse 3.2 or later; that is a build limit, not a supported
minimum.

Windows users install [WinFsp](https://github.com/winfsp/winfsp/releases)
separately; one package covers x64 and ARM64. Install Microsoft's Visual C++
Redistributable too if the installer reports it.

On Ubuntu 24.04 and 26.04, install the distribution's FUSE runtime and
binutils. The `fuse3` package pulls in the matching libfuse3 ABI.

```bash
sudo apt-get update
sudo apt-get install fuse3 binutils
```

On Rocky Linux 9.4 or newer in the 9.x series, run

```bash
sudo dnf install fuse3 fuse3-libs binutils
```

Other distributions use their corresponding packages. StudioFS dynamically
links libfuse3; it does not ship system shared libraries. Since 0.2.1 the Linux
tray uses KSNI over session D-Bus, without GTK3/GLib/libxdo/AppIndicator libraries.
A StatusNotifierItem host such as KDE Plasma is required for an icon. GNOME needs
a compatible AppIndicator/KStatusNotifierItem extension and may not display
tooltips. Without a compatible host/session bus, mounts continue without the
tray. The tray runs in its own process for all mounts, so an unresponsive D-Bus
cannot delay a mount or its completion. A watcher appearing or restarting on an existing bus is handled by the
upstream backend. See [tray details](tray.md). Older 0.2.0 binaries still need
the GTK/AppIndicator packages listed in that release's installation instructions.

macOS users install [macFUSE](https://macfuse.github.io/) themselves and follow
its platform setup requirements. The v0.2.0 release uses its legacy libfuse
backend. Experimental FSKit/MFMount is excluded. The archive does not install
or download macFUSE, WinFsp, or Linux system libraries. The complete native
distribution contract is in
[platform-distribution.md](legal/platform-distribution.md).

Run `studiofs --version` (or `studiofs.exe --version`) after extraction. See
the [user guide](user-guide/en/README.md) for configuration and mounting.

## Reproduce a binary

Use the exact tag or `source_commit` from `BUILD-INFO.json`. Install Rust
1.95.0 and the native build tools: Visual Studio C++ tools on Windows, Xcode
command-line tools on macOS, or a C compiler, make and pkg-config on Linux.
Use Rocky 9 with `fuse3-devel` (CRB) for the shared ABI 3 release or
Ubuntu 26.04 with `libfuse3-dev` for ABI 4. Pass `--fuse-abi 3` or
`--fuse-abi 4` respectively to `tools/release/package.py`.
Ubuntu builders also need:

```bash
sudo apt-get install pkg-config libfuse3-dev
```

macOS builders need the headers from the separately installed macFUSE package.
Disable MFMount discovery before building, even when the framework is installed:

```bash
mkdir -p target/no-mfmount
export STUDIOFS_MFMOUNT_FRAMEWORK_DIR="$PWD/target/no-mfmount"
```

On a native machine matching the chosen download, replace `<target>` with the
table's Rust target triple (not the download suffix):

```bash
rustup toolchain install 1.95.0 --profile minimal
rustup target add --toolchain 1.95.0 <target>
cargo +1.95.0 build -p studiofs --release --locked --target <target>
```

The output is `target/<target>/release/studiofs` (`studiofs.exe` on Windows).
This is the product equivalent of `cargo build --release`; selecting `-p studiofs`
avoids building unrelated workspace test/scenario tools. Exact byte reproduction
also depends on the native toolchain and library versions; this workflow records
identity and linkage evidence, not a promise of bit-for-bit reproducible builds.

The release's `studiofs-v0.3.0-source.tar.gz` contains the exact tracked project
source and build scripts. GitHub also supplies source archives for the tag.
`studiofs-v0.3.0-dependency-source.tar.gz` contains `cargo vendor --locked`
output for every locked Rust dependency, plus `Cargo.lock` and the Cargo source
replacement configuration needed to build offline from it. Separately installed
platform components (WinFsp, macFUSE, libfuse3 and desktop libraries) are not
redistributed. The [publication gate](legal/v0.2.0-publication-gate.md) records
the approval of this delivery method.

## Release notes content

The repository and its GitHub Releases are public, but the issue tracker is
private. Release notes describe what changed and what was verified in terms a
user can check, and contain none of the following:

- issue-tracker identifiers such as `TEAM-1234`, or links to the tracker;
- names of exec plans, agent plans or other working notes, or links to them;
- local run ids, `target/` artifact paths or other machine-local evidence;
- relative links. GitHub does not resolve them in a release body, so link
  documentation with absolute URLs pinned to the tag, for example
  `https://github.com/valandreev/studiofs-cli/blob/v<version>/docs/tests.md`.

After 0.3.0, downgrading to an earlier release is not guaranteed. Leave it out
of release notes and upgrade instructions: no rollback steps and no promises.
The 0.3.0 text about returning to 0.2.8 stays as it is. Older and newer clients
still work together within the
[client support window](persisted-format-compatibility.md).

Commit hashes, public command lines and public pull request links are fine.
Keep detailed internal evidence in the tracker or the exec plan instead, and
check the notes before merging:

```bash
grep -niE 'SFS-[0-9]|linear\.app|exec-?plans|target/|\]\(\.' docs/release-notes/v<version>.md
```

The command should print nothing. The `SFS-EVT` event wire name is a format
identifier, not a ticket.

## Prepare the next release on GitHub

The [Release builds workflow](../.github/workflows/release.yml) runs on a pushed
version tag or manually from Actions. The tag must match the workspace version
in the root `Cargo.toml` (`v<version>`).

1. Merge `docs/release-notes/v<version>.md`. The tag run uses the file from the
   tagged commit as the draft release body, so write it for public readers
   (see [Release notes content](#release-notes-content)).
2. Run the workflow manually on the release branch. It runs every license,
   build, linkage and packaging step and uploads workflow artifacts only, so
   failures show up before a tag exists.
3. After the reviewed branch is merged, tag that exact approved commit:

```bash
git tag -a v<version> <approved-commit> -m "StudioFS v<version>"
git push origin v<version>
```

Do not retag a published version. Manual runs on a branch create workflow
artifacts only; manual runs selecting an existing version tag can retry its
draft. A new workflow must reach the default branch before the Actions UI
offers its manual trigger.

The workflow first checks the license policy and generates release notices.
Missing evidence fails before the seven build jobs start. Check the eight
Linux startup logs in Actions for matching archive hashes across the three
ABI 3 systems per architecture and for the Ubuntu 26.04 ABI 4 results.
Only tag runs exercise transitions on Ubuntu 24.04 and 26.04 on both
architectures. The tagged v0.3.0 updater provides the legacy control.
Manual installation and the updated updater must reject a wrong-ABI payload
with valid checksums and manifest, then verify the original hash and launch.

Record mounted checks separately from startup logs. On Ubuntu 24.04, set
`old` and `new` to the full executable paths. In both terminals, set `volume`
to the test volume name and `parent` to the same empty directory's absolute
path. Then set `mountpoint="$parent/$volume"` in both terminals. StudioFS
appends the volume name unless the path already ends with it. Use this
final path for every mount, check and unmount.

Run foreground mounts in the first terminal. Check and unmount them from
the second. Wait for the foreground command to exit before the next step.

1. With the previous Ubuntu build, run
   `STUDIOFS_LINUX_FUSE_WORKER_THREADS=4 "$old" mount "$volume" "$mountpoint"`.
   Expect a mount with a hard cap of four. Verify with `mountpoint "$mountpoint"`,
   read a test file and unmount with `fusermount3 -u "$mountpoint"`.
2. Confirm `"$new" --version` succeeds with the Rocky ABI 3 package. Run
   `STUDIOFS_LINUX_FUSE_WORKER_THREADS=4 "$new" mount "$volume" "$mountpoint"`.
   Expect a libfuse 3.12+ hard-limit error. Confirm that
   `mountpoint "$mountpoint"` reports no mount.
3. Run `env -u STUDIOFS_LINUX_FUSE_WORKER_THREADS "$new" mount "$volume" "$mountpoint"`.
   Expect a working mount with `hard_worker_limit=false` and only an idle
   worker limit (twice available parallelism, capped at `max_background`).
   Repeat the mountpoint, read and unmount checks. Save both builds' logs.

After the build and runtime gates pass, the tag run creates a **draft**
GitHub Release and uploads all archives, checksum files, linkage logs and the
project source archive. A retry may update that draft; it refuses to overwrite
an already published release. No personal access token is required.

After the new release's checklist records approval for those exact artifacts,
publish the draft using GitHub's **Publish release** button. Then readers can
download from Releases when the repository is public. Standard hosted ARM
runners are available for private repositories too; private builds consume the
account's Actions minutes and can incur runner charges. This workflow does not
change repository visibility.

GitHub references: [hosted runner labels](https://docs.github.com/en/actions/reference/runners/github-hosted-runners),
[release creation](https://cli.github.com/manual/gh_release_create),
[managing releases](https://docs.github.com/en/repositories/releasing-projects-on-github/managing-releases-in-a-repository).
