# Tray indicator

StudioFS shows one icon in the system tray or menu bar for all volumes that are
mounted from the same client root, normally all volumes of the user. No `--tray` option
is needed. The icon appears after the first volume is mounted, in the foreground or with
`--detach`, and disappears after the last one is unmounted. It describes work accepted
by these mounts.

Mounts with different `STUDIOFS_CLIENT_ROOT` values have separate icons. On Windows,
mounts started in different desktop sessions can also have separate icons. Each icon
shows all volumes of its client root.

Volumes that are known but not mounted appear only in the dashboard. Snapshot mounts
are not included, because they accept no changes.

## Colors

| Icon | Meaning |
| --- | --- |
| Red pulse | At least one volume has changes that still need synchronization, or a synchronization that failed. |
| Animated blue and yellow flag | A fresh check confirms that every mounted volume is synchronized. |
| White | No volume is known to be pending, but at least one is starting, does not answer or cannot be confirmed. |

## Tooltip

The tooltip gives the state of all volumes and then one line per volume. Volumes that
need attention come first:

```text
StudioFS: changes pending; keep this computer on
footage: changes pending (48MB left); retrying uploads, check network
archive: sync unconfirmed; status unavailable, check mount
projects: synchronized
```

It lists at most 20 volumes and then says how many more the dashboard shows. A volume
name of more than 32 characters is shortened. The remaining upload size appears only
when every pending length is known. Without it the amount is unknown, not zero.

- Windows limits its own tooltips to 127 characters, so StudioFS draws this text in a
  small window of its own. If that window cannot be created, Windows shows the text
  when it fits, and otherwise the state of all volumes and their number.
- macOS shows a panel below the icon instead of the tooltip of the system.
- On Linux the desktop draws the tooltip. GNOME hosts may not display it even though
  StudioFS supplies the text.

## Open the dashboard

The icon menu has one action, **Open Dashboard**. It opens the same local dashboard as
`studiofs dashboard`. See [launching](local-status-api.md#launching). The action does
not depend on the synchronization state or change it. Mounting never opens a browser.

| Platform | Menu | Double-click |
| --- | --- | --- |
| Windows | Right click | Opens the dashboard |
| macOS | Click | Not available: the first click opens the menu |
| Linux | As the desktop does it, usually a right click | Not available: desktops do not report it separately from a single click |

## Lifecycle

The icon belongs to its own background process, `studiofs internal tray`, one per
client root (`STUDIOFS_CLIENT_ROOT`, by default `~/.studiofs`) and on Windows also per
desktop session. It belongs to no mount and no terminal:

- Each mount asks for the process after its volume is attached. If several mounts
  start at the same time, one process gets `<client-root>/tray/icon.lock` and the
  others exit. On Windows the file is `icon-<session>.lock`.
- When the first mount ends or crashes, the icon stays for the others.
- A mount is active while its process holds `<client-root>/mounts/<name>.lock`. When
  none is left, the process removes the icon and exits. If the desktop blocks this for
  two seconds, the process stops itself.
- Each mount checks once a minute that an icon process exists and starts one if it
  crashed or was stopped. The icon can therefore be missing for up to a minute.
- Without a usable desktop session the process exits at once with code 69, and the
  mount that started it does not try again. A later mount from the desktop shows the
  icon for all volumes.
- On Linux a usable session needs the session bus and one of `DISPLAY`,
  `WAYLAND_DISPLAY` or `BROWSER`, as for opening the dashboard. A mount in an SSH login
  or a service without them starts no icon, even if it shares the bus of the desktop.
  Start a user service that mounts a volume after `graphical-session.target`.
- On Linux the process also exits when its session bus ends, for example after a
  logout. The next mount from the new desktop session shows the icon again for all
  volumes. The mounts themselves are not affected.

A mount never waits for the icon process. A failure to start or show an icon is only
written to the log and changes neither the mount nor its shutdown. Problems of the
icon process are in `<client-root>/logs/tray.log.<date>`. An absent icon does not confirm
synchronization.

A volume that was mounted by an older version keeps its own icon until it is mounted
again. `STUDIOFS_E2E_DISABLE_DASHBOARD=1` also stops mounts from starting the icon
process. It is for test drivers and is not a user setting.

On Linux the icon uses the KSNI/StatusNotifierItem backend over the user's session
D-Bus and needs no X11 or Wayland event loop. A desktop host such as KDE Plasma is
needed to display it. GNOME needs a compatible AppIndicator/KStatusNotifierItem
extension. GTK3, GLib, libxdo and AppIndicator libraries are not required. If the bus is
usable but its StatusNotifierWatcher is absent, the backend waits for it and registers
when it appears or restarts.

## What the states mean

The red pulse means local changes still need synchronization: writer data,
staged or retrying uploads, file-version publication, or metadata acknowledgement.
An upload finishing does not by itself mean the file is published. Keep the
machine running while synchronization is pending; restore connectivity if the
mount is offline.

The animated blue/yellow Ukrainian flag appears only when the shared runtime
contract of every mounted volume confirms remote completion of its accepted data and
metadata.
Ordinary reads, prefetch and unrelated peer writes do not themselves represent
local outbound work. Startup, missing legacy telemetry, failed verification and
stale or unavailable status cannot certify completion and do not show the flag.

The colors present the outbound verdict of the shared
[sync health classifier](diagnostics-sync-health.md), also used by `status` and
Doctor. `pending` and `failed` pulse red, `synchronized` shows the flag, and
`unknown` is white. The tray adds no synchronization rules of its own.

After the state of a volume, the tooltip gives the first reason that applies:

| Tooltip reason | What to do |
| --- | --- |
| `sync failed` | Keep the cache and check upload errors in `studiofs status`. |
| `status stale` or `status unavailable` | Check that the mount responds and the clock is correct. |
| `sync blocked` | Metadata needs a rebootstrap or hit a fatal error. Check `studiofs status`. |
| `offline` | Restore access to the metadata service. |
| `retrying uploads` | Check the network and S3 access. |
| `sync error` | Metadata sync is degraded. Check `studiofs status`. |
| `catching up with shared changes` | Wait for this mount to apply changes from other computers. |

The tooltip says “safe to shut down” only for a fresh confirmed observation.
Applications can write again after that observation. Close applications and
unmount normally before powering off; the tray observation does not replace the
filesystem's shutdown barriers. Local crash recovery from cache is a separate,
weaker guarantee than this indicator's remote synchronization guarantee.

The icon process polls the Health diagnostics of all mounts at the same time, every
300 ms while any of them is starting, active, or unavailable, and every 750 ms when all
are idle. A mount that does not answer does not delay the others by more than one
deadline. Each poll uses the
[local evidence reader](diagnostics-sync-health.md#local-evidence-reader), which
verifies the mount session and has a one-second deadline. The tray also rejects a
reply from any process other than the one in the mount record. After a fatal metadata
error it accepts the failed mount record only while Health also reports the fatal state.
Health reads runtime counters
and pending work without enumerating inode lifecycles; per-inode ZeroIO details are computed only for explicit
RuntimeSnapshot requests. Reported activity expires after two seconds without
a fresh heartbeat, including active upload estimates. Startup remains in its
starting state during the five-second diagnostics grace period. The icon animation
itself performs no PostgreSQL or S3 requests. The same runtime contract and color mapping serve
Windows, macOS and Linux.

Polling pauses are interrupted during shutdown. An in-flight diagnostics request
retains its one-second timeout.

The runtime checks the durable acknowledgement of its own local metadata
journal, not a moving global peer head. It reads that boundary before and after
checking writer, staging, upload and publication owners. Activity leases remain
visible while work moves between those owners, including delayed publication
retries. Overlapping activity, incomplete startup or missing proof prevents a
safe result even when the visible queues happen to be empty.

## Focused Linux checks

The tests below need `dbus-run-session` (`dbus-daemon` on Ubuntu), GNU `timeout`,
`python3-dbus` and `python3-gi`. The Ubuntu CI job runs them. Run from the repository
root, with `STUDIOFS_CLIENT_ROOT` set to a directory under `target/`:

```bash
cargo test --locked -p studiofs --bin studiofs tray:: -- --nocapture
timeout 20s dbus-run-session -- cargo test --locked -p studiofs --bin studiofs \
  tray::supported::tests::linux_backend_updates_and_stops_without_a_watcher \
  -- --exact --ignored --nocapture
timeout 20s cargo test --locked -p studiofs --bin studiofs \
  tray::supported::tests::linux_backend_returns_error_without_a_session_bus \
  -- --exact --ignored --nocapture
cargo build --locked -p studiofs
timeout 60s dbus-run-session -- /usr/bin/python3 tools/test-linux-tray.py target/debug/studiofs
```

Build the test binary first so compilation does not consume the timeout. The two
backend tests exercise startup, icon and tooltip updates and shutdown without a
watcher, and the error without a session bus. The second supplies an invalid bus
address to a child process, so it also works on a desktop.

`tools/test-linux-tray.py` runs the built program on a private bus with synthetic mounts
in a temporary client root. It checks that simultaneous starts give one icon, that
the icon survives the end of the first mount and goes with the last, that the menu
opens the address of the running dashboard, that nothing opens before that, and that
a failed mount starts no icon process. It also covers a missing bus, a bus that never
answers, a bus that ends, a watcher that never replies, and a process without a display
that shares the bus of the desktop.

These checks do not establish rendering or a mounted lifecycle. Before release, check
all colors, the tooltip with several volumes, the menu and the double-click on real
Windows and macOS desktops, and record the results separately from compile and test
results.
