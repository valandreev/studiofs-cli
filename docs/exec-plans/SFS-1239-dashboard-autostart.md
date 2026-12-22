# Keep the local dashboard available while any volume is mounted

This ExecPlan is a living document, maintained in accordance with `.agent/PLANS.md`.

## Purpose / Big Picture

The dashboard is a read-only page on this computer that lists every volume known
to one client root (the directory with StudioFS local state, `~/.studiofs` by
default). Today someone must start it with `studiofs dashboard` or the tray, and
it stops after eight unused hours even if a volume is mounted.

After this change the first successful mount starts it without opening a browser,
later mounts reuse it, and it stays while any volume is mounted. After the last
unmount the eight hours start. The usual address becomes
`http://127.0.0.1:11515/`. A dashboard problem never delays or fails a mount.

## Progress

- [x] (2026-12-22) Read the issue, launcher, mount lifecycle and test drivers.
- [x] (2026-12-22) Service: port 11515 and no idle exit while a mount is active.
- [x] (2026-12-22) Mount: start and keep the service from the attach callback.
- [x] (2026-12-22) Isolation: inherited descriptors, test drivers.
- [x] (2026-12-22) Documentation in English and Ukrainian, checks, local commit.
- [x] (2026-12-22) Review follow-up: mounts keep a working service of another version,
  remaining test drivers opt out, Windows guide explains how to stop the service.
- [x] (2026-12-22) Native Windows run, and a fix for the inherited output of a script.
- [x] (2026-12-22) Environment of the Windows service in the documented order.
- [ ] Native run on macOS, and native Windows tests of the environment order.

## Surprises & Discoveries

- libfuse leaves the socket to its `fusermount3` helper inheritable
  (`crates/studiofs-linux-fuse/csrc/low_level_ops.c` says so for the watchdog).
  The helper unmounts a killed mount when that socket closes. A dashboard started
  by the mount process would hold it for hours and leave a dead mount point. The
  tray on Linux starts before the mount, so this did not happen before.
- `tools/release/windows_cache_upgrade.py` requires that no process holds a file
  in the client root after an unmount. The dashboard holds its lock and log there.

- On Windows a child of `std::process::Command` inherits every inheritable handle,
  also those that a surrounding script passed down. After an unmount the dashboard
  kept the captured output of such a script open, so its reader waited for hours.

## Decision Log

- Decision: reuse the launcher in `crates/studiofs/src/cli/dashboard.rs` as is.
  Rationale: its lock, record and version checks already make concurrent launches
  agree on one process and replace stale or unresponsive ones.
- Decision: a mount is active while `<client-root>/mounts/*.lock` is locked.
  Rationale: every mount holds that lock until it exits and the system releases it
  after a crash. A JSON record can be stale. A lock that cannot be read counts as
  active, because an early exit is the worse mistake. Snapshot mounts count too.
- Decision: the service looks at the locks once a minute and again before an idle
  exit. Rationale: this starts the idle period at the last unmount, to within a
  minute, without contacting a mount.
- Decision: each mount keeps one waiting thread that starts the service again if
  no process serves. Rationale: a service manager such as systemd stops the whole
  process group of the first mount, and with it the dashboard that others use. The
  thread reads one lock per minute and never replaces a running service, so
  mounts of different versions do not compete.
- Decision: a mount reuses a responsive service of any version. The command and the
  tray still replace another version. Rationale: review found that alternating
  mounts of two versions would restart the page each time. After an update the old
  page can stay until `studiofs dashboard`.
- Decision: document removal of `service.json` for Windows, with no new command.
  Rationale: the service already stops by itself when that file is gone, and a
  running `studiofs.exe` cannot be replaced.
- Decision: mark descriptors close-on-exec in the parent before each start.
  Rationale: it needs no code between fork and exec and no particular kernel.
- Decision: on Windows start the service with `CreateProcessW` and no handle
  inheritance. Rationale: it covers handles that this process does not know, and
  stable Rust has no such option. Mount daemons end with the mount and keep `Command`.
- Decision: compare names of its environment variables with `CompareStringOrdinal`.
  Rationale: Windows wants the block in this order, and the standard library matches
  names in the same way. ASCII rules would keep both `Ä` and `ä`.
- Decision: `STUDIOFS_E2E_DISABLE_DASHBOARD=1` for test drivers only.
  Rationale: drivers create many client roots and check for open files.

## Outcomes & Retrospective

Tested product commit: `cfba14050eef8daa6c49d157cb64a45a6177360d`, Linux x86-64,
debug build.

Before the change, the test for active mounts failed because the service had
exited, the port test failed on the old number, and the descriptor test failed
because the service kept the socket open. All pass now: 16 launcher and lifecycle
tests, 63 mount session tests, 12 HTTP server tests, 15 collector tests, 18 E2E
client tests and the source policy tests. Clippy for `studiofs` and `studiofs-e2e`
reports nothing.

Two runs used real FUSE mounts with disposable PostgreSQL and RustFS containers, a
private home and client root, and an explicit cache per mount. A detached mount
returned in about 0.2 s and the page answered at port 11515. A foreground mount
used the same process. The page stayed after the first volume was unmounted. After
the service was killed, the remaining mount started it again within 58 s. That
mount was then killed and `fusermount3` detached it at once. No browser was opened
until `studiofs dashboard`. With an unusable dashboard directory the mount still
returned in about 0.2 s and logged one warning.

On Windows 11 with WinFsp, two disposable volumes shared one page at port 11515, no
browser opened, and the page stayed after the last unmount. A new test failed because
the service held the output of a script that ran a mount; it passes with the fix. In
the native run that output then ended within 0.1 s of the unmount.

Not verified: macOS builds and mounts, a snapshot mount with a real backend, a
systemd unit, and the full eight hours, which tests shorten.

## Context and Orientation

`crates/studiofs/src/cli/dashboard.rs` holds the launcher (`Launcher::launch`) and
the service loop (`serve_root`). `crates/studiofs/src/dashboard.rs` is the HTTP
server. `crates/studiofs/src/cli/mount/session.rs` runs a mount. `--detach` starts
the same command again as a background process, so both modes reach
`MountRuntimeGuard::serve_foreground`. It passes the platform backend a callback
that runs once the native mount is attached, on every platform. That callback runs
on the thread that then serves the mount, so it must return at once.

## Plan of Work

In `cli/dashboard.rs` change the port, renew the idle period while a mount is
active, and add `keep_while_mounted`. It starts a named thread that launches the
service, then waits on a channel. The channel closes when the backend returns.
`records.rs` gets `any_mount_active` next to `lock_held`. `MountSession::prepare`
and `prepare_snapshot` install the hook; unit tests that build a mount directly do
not, so no test starts a real service. Update `docs/local-status-api.md`,
`docs/tray.md`, `docs/e2e-runner-contract.md` and chapter 22 in both languages.

## Concrete Steps

Run from the repository root with `HOME` and `STUDIOFS_CLIENT_ROOT` set to
directories under `target/`:

    cargo test -p studiofs --bin studiofs dashboard
    cargo test -p studiofs --bin studiofs cli::mount::session
    cargo clippy -p studiofs -p studiofs-e2e --all-targets -- -D warnings
    cargo fmt --all --check && git diff --check

## Validation and Acceptance

Tests cover no, one and several active mounts, concurrent starts, an idle exit
after the last unmount, a taken port, a start without a browser, a restart after
the service dies, a failing start and an early end of the mount. A mount hook test
shows that the callback runs only after attachment. If FUSE and disposable
services are available, two real mounts share one page at port 11515.

## Idempotence and Recovery

The change stores nothing new and all steps can be repeated. Deleting
`<client-root>/dashboard/service.json` stops a service.

## Interfaces and Dependencies

No new dependency, HTTP route or persisted format.
