# Show one tray icon for all mounted volumes

This ExecPlan is a living document, maintained in accordance with `.agent/PLANS.md`.

## Purpose / Big Picture

Each mount process shows its own tray icon today, so three mounted volumes give
three identical icons. After this change one icon stands for all volumes that are
mounted from one client root (the directory with StudioFS local state,
`~/.studiofs` by default). It pulses red while any of them has unsynchronized
changes, shows the flag only when all are confirmed, and is white otherwise. Its
tooltip has one line per volume. A double-click opens the dashboard where the
desktop reports one; the menu action stays everywhere.

## Progress

- [x] (2026-12-22) Read the issue, tray, dashboard launcher and mount lifecycle.
- [x] (2026-12-22) Combined state and tooltip text, with tests.
- [x] (2026-12-22) Helper process and its lifecycle, with tests.
- [x] (2026-12-22) Mounts start the helper instead of owning an icon.
- [x] (2026-12-22) Windows hover window and double-click, macOS multiline panel. Checked
  only by the compiler and Clippy.
- [x] (2026-12-22) Real D-Bus and FUSE runs with disposable services.
- [x] (2026-12-22) Documentation in English and Ukrainian, checks, local commit.
- [x] (2026-12-22) Native Windows and macOS checks of `6db3ce4f4`, done separately from
  this implementation.
- [ ] Native macOS check that only the panel of StudioFS appears.

## Surprises & Discoveries

- `tray-icon` 0.26.1 reports success on Windows even when no taskbar exists. It
  waits for one. A helper started by a background session would keep the lock
  without ever showing an icon.
- On Windows the first click of a double-click opens the menu unless
  `with_menu_on_left_click(false)` is set. The library can miss the moment when the
  pointer leaves a slowly crossed icon, and sends no such event after a single move.
- Windows limits its own tooltip to 127 UTF-16 units, about two volumes.
- The library reports double-clicks only on Windows. On macOS the first press opens
  the menu. StatusNotifierItem on Linux has one "activate" call, which hosts send
  after a single click or a double-click.
- The FUSE run showed that a mount gave up after its helper was killed, because it took
  every failed exit for a missing desktop. Now only exit code 69 means that. Code 1 is
  also what a forced end on Windows gives.
- A review found that the Linux backend waits forever on a dead session bus, so the old
  helper kept the lock and a new desktop session got no icon. It also found that a
  helper without a display could take the icon of the desktop on a shared bus, where its
  menu could not open a browser.
- The native macOS check showed the tooltip of the system on top of the panel. The icon
  now gets it only if there is no panel, as on Windows.
- The Ubuntu CI job failed because a removed icon still looked like a dead bus. On few
  CPUs the backend shuts its socket down but never closes it. This was a defect of the
  helper: when a volume was mounted while the last one ended, the helper showed a new
  icon and then stopped itself. The helper now ignores the sockets that it closed.
- A review found that a mount which starts during a blocked removal reset the only
  deadline, so the helper could keep the lock for good. The removal now has its own
  deadline of two seconds. After 16 connections that the backend left open, the helper
  exits and a mount starts a new one within a minute.
- Three tests were wrong outside Linux. The keeper tests ran a shell that the Windows
  launcher cannot start that way, so exit codes were lost and one test passed for the
  wrong reason. One test unlocked a file twice, which Windows refuses. One set a socket
  timeout after the other end was closed, which macOS refuses.
- The diagnostics fixture of the tests returned before its socket was bound. Under load
  about 5% of the tray test runs failed, including older tests. The fixture now waits
  for the socket. The product was not affected: its next poll succeeds.

## Decision Log

- Decision: a separate process shows the icon. Each mount starts it after its native
  mount is attached and then checks once a minute that one exists.
  Rationale: it survives the end of any mount, and no tray problem can reach a mount.
  The dashboard service works in the same way.
- Decision: the helper holds `<client-root>/tray/icon.lock` while it shows an icon.
  Before it exits it removes the icon, releases the lock and looks for mounts once
  more. Rationale: a mount locks its own file before it looks at this one. So either
  the mount sees the free lock or the helper sees the mount.
- Decision: on Windows the lock name contains the session number.
  Rationale: a mount of a scheduled task must not take the icon from the desktop.
- Decision: a mount is active while its `<client-root>/mounts/*.lock` is locked, as for
  the dashboard. An unreadable owner counts as active and unknown. Read-only snapshot
  mounts are left out. Rationale: they had no icon before and accept no changes.
- Decision: the monitor thread ends the process if no volume is mounted for two
  seconds and the icon thread still did not stop. Rationale: D-Bus can block forever,
  and the lock must become free.
- Decision: a mount does not try again after a helper reported that no tray exists.
  Rationale: a server would otherwise start one process per mount and minute.
- Decision: the monitor thread looks for a hung-up Unix socket of the helper and ends
  the process after two such polls in a row. Rationale: the backend does not report the
  loss, this needs no new dependency, and it works while the icon thread is blocked. A
  socket that is not connected yet looks the same, hence two polls. Sockets of removed
  icons are remembered and ignored.
- Decision: on Linux the helper first applies the check that the browser action uses.
  Rationale: an icon whose only action fails must not keep others away.
- Decision: no double-click on macOS and Linux; the menu action remains.
  Rationale: see the discoveries. The issue asks for the menu where the host does not
  deliver double-clicks.
- Decision: `STUDIOFS_E2E_DISABLE_DASHBOARD=1` also stops mounts from starting the
  helper. Rationale: every test driver sets it for the same reason.

## Outcomes & Retrospective

One icon now stands for all mounted volumes of a client root. All checks below ran on
Linux with private directories, a private D-Bus and disposable PostgreSQL and S3
containers.

- Before the change six of the first seven tests in `tools/test-linux-tray.py` failed,
  because no shared helper existed. The seventh checks that a failed mount starts none.
  Reviews added three, for a dead bus, a headless helper and a blocked removal. Each
  failed before its fix. All ten pass now.
- 50 tray unit tests pass. After the fixture fix 766 runs in parallel had no failure.
- Three real FUSE mounts started at the same time gave one helper and one icon. With the
  object storage paused, a 48 MiB file gave a red icon and "changes pending (48MB left)"
  for its volume. The flag returned after the upload, and reads did not change it.
  Killing the first mount kept the icon. The last unmount took 0.5 s and removed it. No
  browser was opened.
- A mount without a display worked and its helper exited, although it shared the bus of
  the desktop. A later mount on the desktop showed both volumes. A killed helper was
  replaced after 60 s.
- After the session bus of a mount was killed, its helper exited within a second. The
  mount still worked, and the next mount on another bus showed both volumes.
- Clippy accepts the Windows and macOS code including its tests. For this the native C
  parts were replaced by stubs, so nothing was linked or run there.

- Native Windows, reported by the separate check: two WinFsp mounts shared one icon, the
  hover text listed both, the double-click and the menu opened the dashboard, and
  unmounting one and then the other behaved as described. The three
  `dashboard_environment_*` tests passed.
- Native macOS, reported by the separate check: two mounts shared one icon with correct
  colors, and the menu, the first and last unmount and the restart of the helper worked.

Not verified: a graphical Linux desktop, the Windows hover text at several screen scales,
the corrected tests on Windows and macOS, and the macOS tooltip after its fix.

## Context and Orientation

`crates/studiofs/src/tray.rs` draws the icon and maps the shared health verdict to a
colour. `crates/studiofs/src/diagnostics/collector.rs` reads the health of one mount
over a local socket within one second and never contacts PostgreSQL or S3.
`crates/studiofs/src/cli/dashboard.rs` starts a detached process and
`crates/studiofs/src/cli/mount/session.rs` runs hooks once a mount is attached.
`tools/test-linux-tray.py` tests the real binary against a private D-Bus.

## Plan of Work

`tray/overview.rs` gets the combined state and the text. `tray/service.rs` gets the
list of active mounts, the lock and the thread of a mount that keeps the helper
running. `tray.rs` runs the helper: one thread reads all mounts at the same time and
the main thread draws. `tray/hover.rs` draws the Windows hover text.
`tray/linux.rs`, the helper owned by one mount, is removed.

## Concrete Steps

Run from the repository root with `HOME` and `STUDIOFS_CLIENT_ROOT` set to
directories under `target/`:

    cargo test --locked -p studiofs --bin studiofs tray::
    cargo test --locked -p studiofs --bin studiofs cli::mount::session
    cargo build --locked -p studiofs
    dbus-run-session -- /usr/bin/python3 tools/test-linux-tray.py target/debug/studiofs
    cargo clippy --locked -p studiofs --all-targets -- -D warnings
    cargo fmt --all --check && git diff --check

## Validation and Acceptance

Tests cover one and several mounts, red for any pending or failed one, the flag only
for all confirmed ones, unknown and stale ones, removal of a mount, simultaneous
starts, the end of the first mount, the end of the last mount, no session bus, a
blocked D-Bus and the address that the menu action opens. Windows and macOS need a
native check of the tooltip and clicks.

## Idempotence and Recovery

The change stores nothing except an empty lock file. All steps can be repeated.

## Interfaces and Dependencies

No new package, setting or persisted format. The `windows` crate gets features for
drawing, scaling and the session number.
