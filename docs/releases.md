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
| `aarch64-apple-darwin.tar.gz` | `aarch64-apple-darwin.tar.gz` | `aarch64-apple-darwin` | macOS Apple Silicon | `macos-15` |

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

## Standalone installation from 0.3.1

Use a local source checkout with native Python 3.9+ and the platform requirements below.
The PowerShell and shell scripts share a standard-library verifier. No installed StudioFS,
Rust toolchain or administrator access is needed to install the CLI. See the
[Windows](user-guide/en/10-install-studiofs-on-windows.md),
[macOS](user-guide/en/11-install-studiofs-on-macos.md) and
[Linux](user-guide/en/12-install-studiofs-on-linux.md) instructions for PATH and removal.
The scripts check the newest stable official package. Linux requires the 0.3.1 package
metadata and will stop if the required variant or metadata is unavailable.
Reruns accept identical bytes. To replace a different, trusted older StudioFS executable
after unmounting, provide its SHA-256 with `-ReplaceSha256` or `--replace-sha256`.
This authorizes running that file with `--version`. Never provide the hash of an unknown file.

Concurrent installers recheck the destination and activate under an operating system
lock. Unix keeps an empty `.studiofs-install.lock` beside the installed executable.
Windows uses a named mutex. If another installer holds the lock, retry after it exits.

If an interrupted installation leaves a `.studiofs-install-*` folder beside the executable,
wait for all installers to exit. Inspect the folder and remove only that abandoned staging
directory. Rerunning the installer leaves other folders alone.

### Offline candidate checks

Run `python3 -B -m unittest tools.release.test_install_cli tools.release.test_linux_runtime`.
For native acceptance, put trusted tag-built archives and matching sidecars together in
`target/release-assets`. Local mode trusts that directory in place of GitHub. Use a fresh
disposable directory, repeat the command, then compare the installed SHA-256 with
`binary_sha256` and check the exact version. Development version strings must fail.

```powershell
.\tools\install.ps1 -InstallDir target\installer-win -Assets target\release-assets -Version 0.3.1
Get-FileHash target\installer-win\studiofs.exe
.\target\installer-win\studiofs.exe --version
```

```sh
sh tools/install.sh --dir target/installer-unix --assets target/release-assets --version 0.3.1
target/installer-unix/studiofs --version
# Linux uses sha256sum. On macOS use shasum -a 256.
sha256sum target/installer-unix/studiofs
```

For the Ubuntu 26.04 transition, seed another directory with a fresh copy of the
source-built v0.3.0 executable named `studiofs`. Record its hash, ELF dependencies and
version. Run the shell command against that directory with `--replace-sha256` and the
recorded digest. Repeat without the hash. From another fresh copy, use the wrong-ABI
fixture generated by `tools/release/linux_transition.py` as the assets directory.
Require rejection, unchanged hash and a working 0.3.0. Keep these results separate
from manual and updater tests.

## Linux packages from 0.3.1

**First update from a source build of 0.3.0 on Ubuntu 26.04 (ABI 4).**
Skip `studiofs upgrade` this once. The old updater selects the ABI 3 archive
even on an ABI 4-only system. Unmount first. Use the standalone installer or manually install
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

Windows users install [WinFsp](https://github.com/winfsp/winfsp/releases)
separately, matching their machine architecture. The MSVC runtime must also be
available; use Microsoft's supported Visual C++ Redistributable if needed.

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
tray. Linux isolates the tray in an owned helper; an unresponsive D-Bus cannot
hold mount completion beyond the helper's two-second shutdown grace and
500 ms post-kill reap window. A watcher appearing or restarting on an existing bus is handled by the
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
