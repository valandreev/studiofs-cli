# Replace the Python CLI installer with simple shell and PowerShell scripts served from studiofs.app


This is a living ExecPlan governed by `.agent/PLANS.md`. Linear issue: SFS-1232 (project Refactor).
Baseline: `main` at `6b0316127` on 2026-12-20, branch
`feature/sfs-1232-replace-the-python-cli-installer-with`.


## Purpose / Big Picture


A new user should install the StudioFS command-line program with one command and no Python.
On macOS or Linux the command is `curl -fsSL https://studiofs.app/install.sh | sh`. On Windows,
in PowerShell, it is `irm https://studiofs.app/install.ps1 | iex`. After it finishes, a new
terminal finds `studiofs`. The installer also lists any missing system components (FUSE,
macFUSE, WinFsp, Visual C++ runtime) and says how to install them. Running it again on a
machine that already has StudioFS never replaces the program; it only adds a missing PATH
entry for the standard folder. It prints where StudioFS is and tells the user to run
`studiofs upgrade`, the built-in self-updater (`crates/studiofs/src/cli/upgrade.rs`).

The previous installer (`tools/install.sh`, `tools/install.ps1`, `tools/release/install_cli.py`,
added in 0.3.1) required Python 3.9+, ran only from a source checkout, and also replaced
existing executables, which needed hash authorization, locks and ELF inspection. All of
that is removed.


## Progress

- [x] (2026-12-20 18:00Z) Linear issue SFS-1232 created and moved to In Progress; branch created.
- [x] (2026-12-20 18:20Z) Hermetic tests `tools/site/test_install_sh.py` written; red: 13 of 13
  failed with `sh: .../site/install.sh: No such file or directory`.
- [x] (2026-12-20 18:40Z) `site/install.sh` implemented; 13/13 pass on macOS (bash as sh), Ubuntu
  24.04 (dash) and Rocky 9 containers; `shellcheck -s sh` clean.
- [x] (2026-12-20 19:30Z) `tools/site/test_install_ps1.py` (Windows-only, skipped elsewhere) and
  `site/install.ps1` written. Red/green not observable locally: no Windows host. PowerShell
  7.7.1 (arm64 Linux container): 0 parse errors, ASCII only, `iex` of the text stops at the OS
  guard, PSScriptAnalyzer reports nothing for 5.1/7 syntax, command and type compatibility
  (Write-Host excluded on purpose).
- [x] (2026-12-20 19:40Z) `site/_headers`; local `wrangler dev` returns `text/plain` for both
  scripts and 404 for `/_headers`.
- [x] (2026-12-20 19:10Z) Python installer, its tests and CI references removed; `linux.yml`
  runs the shell tests and shellcheck, `windows-installer.yml` the PowerShell tests.
- [x] (2026-12-20 19:25Z) User guides (en/uk), quick starts, `docs/releases.md` and
  `tools/release/linux-packages.md` updated.
- [x] (2026-12-20 18:50Z) Live checks with the real v0.3.1 release: Ubuntu 24.04 (arm64 and
  amd64), Ubuntu 26.04 (selected `-fuse4`), Rocky 9, macOS host. Each installed, a second run
  said "already installed" and pointed to `studiofs upgrade`, and a new shell found `studiofs`.
  Ubuntu without fuse3 stopped before downloading with `sudo apt install fuse3`.
- [x] (2026-12-20 20:30Z) Review round on PR #1246. Shell tests for two new cases were red
  first, then green (15/15 on macOS, dash, Rocky): a binary that appears mid-install is never
  overwritten (hard-link activation), and a rerun after a partial install finishes PATH.
  PowerShell: unique staging name and no-overwrite `File.Move`, PATH repair on rerun,
  native-view VC++ detection from 32-bit PowerShell, a unique variable name for the PATH
  change broadcast, and test cleanup when the user Path value is absent. CI's newer shellcheck
  flagged SC2015 (`A && B || C`), now rewritten as an `if`.
- [x] (2026-12-20 21:10Z) Live test on the maintainer's Windows workstation (Windows 26H2
  build 26300, AMD64, PowerShell 5.1.26100 and 7.6.11, WinFsp 2.2 "2026 Beta5", VC++ x64).
  A rerun over the real install said "already installed" and left the executable unchanged.
  Fresh isolated installs worked in both shells: version 0.3.1, the binary hash matched the
  release, Path kind stayed REG_EXPAND_SZ with exactly one entry, and the rerun was idempotent.
  Defect: in PowerShell 7, `SetEnvironmentVariable(name, $null, 'User')` left an empty
  `STUDIOFS_INSTALLER_<guid>` value, because PowerShell passes "" for $null. Fixed with
  `[NullString]::Value`; the Windows test now asserts that no such value remains.
- [ ] Windows: CI on `windows-2025` and a live check by the maintainer (follow-up; failures
  become a separate issue).


## Surprises & Discoveries

- `studiofs upgrade` on Linux runs `/usr/bin/readelf` (`crates/studiofs/src/cli/upgrade/package/linux.rs`),
  so binutils stays in the Linux prerequisites report, although the installer no longer needs it.
- `studiofs doctor` accepts a WinFsp DLL file version of 2.1 or later
  (`crates/studiofs/src/cli/doctor/platform.rs`), while user guides say "WinFsp 2026 or later".
  The installer checks the same DLL version rule as doctor and names the release "2026 or later".
- CI (windows-2025, first run on PR #1246) failed 3/3: Windows PowerShell 5.1 started from
  PowerShell 7 inherits PSModulePath and cannot find `Get-FileHash` (a script-module function).
  A user who types `powershell` inside a pwsh terminal hits the same thing. The script now uses
  .NET for SHA-256 and `System.IO.Compression.ZipFile` for extraction (only the program entry),
  so it no longer depends on script-module commands such as `Get-FileHash` or `Expand-Archive`.


## Decision Log

- Decision: The installer only installs on a clean machine; an existing `studiofs` (standard
  path or anywhere on PATH) is never replaced, and the run ends with advice to run `studiofs upgrade`. It never runs the
  upgrade. Rationale: the maintainer asked for "simple and reliable"; upgrade logic already
  exists in Rust. Date: 2026-12-20.
- Decision: Scripts live in `site/` and are served by the existing Cloudflare Worker at
  `https://studiofs.app/install.sh` and `/install.ps1`. `site/_headers` forces
  `text/plain` so `irm | iex` receives a string. Rationale: one stable URL, deployed by the
  existing `deploy-site.yml` on push to main. Date: 2026-12-20.
- Decision: Always install the latest stable release, resolved through the
  `https://github.com/valandreev/studiofs-cli/releases/latest` redirect (GitHub never points
  it at drafts or prereleases). No version parameter. Date: 2026-12-20.
- Decision: Verify only the release `.sha256` sidecar. It detects a corrupted download, not a
  compromised release; the maintainer accepted this. Date: 2026-12-20.
- Decision: Linux package choice follows the installed library: `libfuse3.so.4` selects the
  `-fuse4` package, `libfuse3.so.3` the regular one. With no libfuse3 at all the installer
  stops before downloading and prints the install command, because the right package cannot
  be chosen. glibc below the package minimum also stops it. Every other missing component is
  reported after the binary is installed and never blocks installation.
- Decision: PATH is added automatically. Unix appends one marked line to the profile of the
  user's login shell (zsh `~/.zshrc`, bash `~/.bashrc` on Linux or `~/.bash_profile` on macOS,
  fish `~/.config/fish/conf.d/studiofs.fish`, otherwise `~/.profile`). Windows appends to the
  user `Path` in `HKCU:\Environment`, keeping its expandable type, and broadcasts the change.
- Decision (review): sh activation has no fallback for folders without hard links; it fails
  with a clear message instead of risking a replace. Both scripts also finish PATH when
  another run won activation.
- Decision (review): an existing install is still never replaced, but a rerun adds a missing
  PATH entry for the standard folder, so an interrupted install can be finished by rerunning.
- Decision: macFUSE minimum for the report is 5.5 (the version on the maintainer's test stand).
- Decision: One environment variable exists only for tests: `STUDIOFS_INSTALL_RELEASES`, a base
  URL replacing the GitHub releases URL. Install location follows `HOME` / `LOCALAPPDATA`, so
  tests redirect it by changing those.
- Decision: The Windows script writes the user Path through `Microsoft.Win32.Registry` with an
  explicit `ExpandString` kind instead of `Set-ItemProperty -Type`, which PSScriptAnalyzer could
  not confirm for 5.1. It never starts `studiofs.exe` while components are missing, because a
  missing DLL opens a Windows error dialog.


## Outcomes & Retrospective

The installer is now two dependency-free scripts served from the website, about 230 lines of sh and
170 lines of PowerShell, replacing about 410 lines of Python and wrappers. Linux and macOS behavior
is proven on real systems against the published 0.3.1 release. Windows is proven only by static
analysis until CI and the maintainer's live check run.


## Context and Orientation

Release packages are published to the GitHub repository `valandreev/studiofs-cli`. For release
0.3.1 the relevant assets are named `studiofs-0.3.1-<target>.<ext>` with targets
`x86_64-linux-gnu`, `x86_64-linux-gnu-fuse4`, `aarch64-linux-gnu`, `aarch64-linux-gnu-fuse4`,
`aarch64-apple-darwin` (extension `tar.gz`) and `x86_64-pc-windows`, `aarch64-pc-windows`
(extension `zip`). Each has a sidecar `<asset>.sha256` containing `<lowercase hex>  <asset>`.
Inside each archive is one folder named like the asset without its extension, holding
`studiofs` (or `studiofs.exe`) and `BUILD-INFO.json`. The "FUSE ABI" is the major version of
the Linux FUSE library the binary links to: ABI 3 (`libfuse3.so.3`, needs FUSE 3.10.2+ and
glibc 2.34+) for Ubuntu 24.04 and Rocky 9, ABI 4 (`libfuse3.so.4`, FUSE 3.18.2+, glibc 2.43+)
for Ubuntu 26.04. These numbers are in `tools/release/linux-packages.json`, which also feeds
release packaging and the Rust updater and therefore stays.

The website is static files in `site/`, deployed to `studiofs.app` by
`.github/workflows/deploy-site.yml` with `wrangler.jsonc`. A file `site/_headers` sets response
headers and is not served itself.


## Plan of Work

Milestone 1 (Unix). Write `tools/site/test_install_sh.py`, a Python unittest (tests may use
Python; the installer may not). It builds a fake release (a tiny shell-script `studiofs`
printing `studiofs 0.3.1`, packed like a real asset with a correct sidecar), serves it from a
local HTTP server that answers `/releases/latest` with a redirect to `/releases/tag/v0.3.1`, and
runs `sh site/install.sh` with a temporary `HOME`, `STUDIOFS_INSTALL_RELEASES` pointing at the
server, and a stub directory first on `PATH` that fakes `uname`, `sysctl`, `ldconfig`,
`getconf`, `fusermount3` and `defaults`. Cases: Linux x86_64 ABI 3, ABI 4, aarch64; Linux
without libfuse3 (stops, no download); old glibc (stops); old fusermount3 (reported); checksum
mismatch (nothing installed); macOS under Rosetta selects aarch64; Intel Mac refused; macFUSE
missing or 5.4 reported; second run says already installed and downloads nothing; studiofs
elsewhere on PATH; profile line written once; PATH already containing the folder leaves the
profile alone. Then write `site/install.sh` (POSIX sh, whole body in `main` so a truncated
download cannot run half a script).

Milestone 2 (Windows). Write `tools/site/test_install_ps1.py`, skipped except on Windows, using
a renamed system executable as the fake `studiofs.exe` inside a fake zip release. It checks a
fresh install into `%LOCALAPPDATA%\Programs\StudioFS`, the user Path entry, the WinFsp report
when the DLL is hidden, the already-installed message and a checksum mismatch; it restores the
user Path afterwards. Write `site/install.ps1` compatible with Windows PowerShell 5.1 (no
`??`, ternary or `-UseBasicParsing` omission; TLS 1.2 enabled; errors via `throw`, never
`exit`, so `iex` does not close the window). Validate parsing and PSScriptAnalyzer
(including 5.1 syntax compatibility) with the `mcr.microsoft.com/powershell` Docker image.

Milestone 3 (cleanup and docs). Delete `tools/install.sh`, `tools/install.ps1`,
`tools/release/install_cli.py`, `tools/release/test_install_cli.py`,
`tools/release/test_windows_installer.py`. Point `.github/workflows/linux.yml` and
`.github/workflows/windows-installer.yml` at the new tests. Add `site/_headers`. Rewrite the
installer sections of `docs/user-guide/{en,uk}/10,11,12-*.md`, the quick starts and
`docs/releases.md`. Historical release notes stay unchanged.


## Validation and Acceptance

From the repository root:

    python3 -B -m unittest discover -s tools/site -p 'test_install_*.py' -v
    shellcheck -s sh site/install.sh

Live Linux checks against the real GitHub release run in containers, for example:

    docker run --rm -v "$PWD/site:/s:ro" ubuntu:24.04 sh -c \
      'apt-get update -qq && apt-get install -y -qq curl ca-certificates fuse3 >/dev/null && sh /s/install.sh && ~/.local/bin/studiofs --version'

Expected: the installer prints the installed path and `studiofs 0.3.1`; a second run prints
that StudioFS is already installed and to run `studiofs upgrade`.


## Idempotence and Recovery

The installer writes only `~/.local/bin/studiofs` (or `%LOCALAPPDATA%\Programs\StudioFS\studiofs.exe`)
and one PATH entry. It downloads into a temporary folder removed on exit and moves the
binary into place only after the checksum matches. Rerunning is safe.


## Interfaces and Dependencies

`site/install.sh` needs `curl`, `tar`, `uname`, and `sha256sum` or `shasum`. `site/install.ps1`
needs Windows PowerShell 5.1 or PowerShell 7 on Windows 10/11 x64 or ARM64.
