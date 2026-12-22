#!/usr/bin/env python3
"""Run the real shared tray helper on a private D-Bus with synthetic mounts.

Start it under dbus-run-session. A synthetic mount is a locked file and a record
in a temporary client root; no volume, database or object storage is used.
"""

import fcntl
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest

if len(sys.argv) < 2:
    sys.exit("usage: test-linux-tray.py <binary> [unittest options]")

import dbus
import dbus.service
from dbus.mainloop.glib import DBusGMainLoop
from gi.repository import GLib


BINARY = Path(sys.argv.pop(1)).resolve()
TARGET = Path(__file__).resolve().parents[1] / "target"
WATCHER = "org.kde.StatusNotifierWatcher"
ITEM = "org.kde.StatusNotifierItem"
MENU = "com.canonical.dbusmenu"
# The exit code that tells a mount not to try again.
NO_DESKTOP = 69

DBusGMainLoop(set_as_default=True)


class Watcher(dbus.service.Object):
    """The desktop side that receives new icons."""

    def __init__(self, bus, answers):
        super().__init__(bus, "/StatusNotifierWatcher")
        self.answers = answers
        self.items = []
        # The name is released with this object.
        self.name = dbus.service.BusName(WATCHER, bus=bus, do_not_queue=True)

    @dbus.service.method(WATCHER, in_signature="s", out_signature="",
                         async_callbacks=("reply", "error"))
    def RegisterStatusNotifierItem(self, name, reply, error):
        self.items.append(str(name))
        if self.answers:
            reply()


class TrayTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory(prefix="tray-", dir=TARGET)
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        (self.root / "mounts").mkdir()
        self.bus = dbus.SessionBus(private=True)
        self.addCleanup(self.bus.close)

    def watch(self, answers=True):
        watcher = Watcher(self.bus, answers)
        self.addCleanup(watcher.remove_from_connection)
        return watcher

    def mount(self, volume):
        """Hold the lifecycle lock as a mount process does."""
        path = self.root / "mounts" / volume
        path.with_suffix(".json").write_text(json.dumps(
            {"pid": 1, "volume": volume, "mount_point": volume, "status": "live"}))
        lock = path.with_suffix(".lock").open("w")
        self.addCleanup(lock.close)
        fcntl.flock(lock, fcntl.LOCK_EX)
        return lock

    def helper(self, address=None, headless=False, **overrides):
        env = dict(os.environ, STUDIOFS_CLIENT_ROOT=str(self.root), HOME=str(self.root))
        for name in ("DISPLAY", "WAYLAND_DISPLAY", "WAYLAND_SOCKET", "BROWSER"):
            env.pop(name, None)
        if not headless:
            env["BROWSER"] = "unused"
        if address:
            env["DBUS_SESSION_BUS_ADDRESS"] = address
        env.update(overrides)
        child = subprocess.Popen([str(BINARY), "internal", "tray"], env=env,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True)
        self.addCleanup(self.reap, child)
        return child

    @staticmethod
    def reap(child):
        if child.poll() is None:
            child.kill()
        child.communicate(timeout=5)

    def wait(self, what, done, seconds=10):
        """Serve D-Bus until the condition is true."""
        context = GLib.MainContext.default()
        deadline = time.monotonic() + seconds
        while not (result := done()):
            self.assertLess(time.monotonic(), deadline, what)
            while context.iteration(False):
                pass
            time.sleep(0.01)
        return result

    def tray_lock_is_free(self):
        with (self.root / "tray" / "icon.lock").open("r") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
        return True

    def tooltip(self, item):
        properties = dbus.Interface(self.bus.get_object(item, "/StatusNotifierItem"),
                                    dbus.PROPERTIES_IFACE)
        return str(properties.Get(ITEM, "ToolTip")[3])

    def test_simultaneous_mounts_share_an_icon_until_the_last_unmount(self):
        watcher = self.watch()
        first, second, third = map(self.mount, ("first", "second", "third"))
        helpers = [self.helper() for _ in range(4)]
        self.wait("an icon appears", lambda: watcher.items)
        self.wait("the other helpers exit",
                  lambda: sum(child.poll() is None for child in helpers) == 1)
        self.assertEqual(sorted(child.poll() or 0 for child in helpers), [0] * 4)
        self.assertEqual(len(watcher.items), 1, watcher.items)
        item = watcher.items[0]
        owner = next(child for child in helpers if child.poll() is None)

        def lines():
            return self.tooltip(item).splitlines()

        unknown = "sync unconfirmed; status unavailable, check mount"
        self.wait("every mount is listed", lambda: lines() == [
            "StudioFS: sync unconfirmed",
            *(f"{name}: {unknown}" for name in ("first", "second", "third"))])

        first.close()
        self.wait("the first mount leaves the list", lambda: lines() == [
            "StudioFS: sync unconfirmed",
            *(f"{name}: {unknown}" for name in ("second", "third"))])
        self.assertIsNone(owner.poll())
        third.close()
        self.wait("the third mount leaves the list", lambda: len(lines()) == 2)
        self.assertEqual(len(watcher.items), 1, "the icon must not be replaced")

        second.close()
        self.assertEqual(owner.wait(timeout=5), 0)
        self.assertFalse(self.bus.name_has_owner(item))
        self.assertTrue(self.tray_lock_is_free())

    def test_menu_opens_the_running_dashboard_and_nothing_opens_before(self):
        watcher = self.watch()
        opened = self.root / "opened"
        tools = self.root / "bin"
        tools.mkdir()
        browser = tools / "xdg-open"
        browser.write_text(f'#!/bin/sh\necho "$1" >> "{opened}"\n')
        browser.chmod(0o755)
        self.addCleanup(self.stop_dashboard)
        mounted = self.mount("projects")
        helper = self.helper(PATH=f"{tools}:{os.environ['PATH']}")
        self.wait("an icon appears", lambda: watcher.items)
        item = self.bus.get_object(watcher.items[0], "/MenuBar")
        menu = dbus.Interface(item, MENU)
        _revision, layout = menu.GetLayout(0, -1, dbus.Array([], signature="s"))
        entries = {str(child[1].get("label", "")).replace("_", ""): child[0]
                   for child in layout[2]}
        self.assertEqual(list(entries), ["Open Dashboard"])
        self.assertFalse(opened.exists())
        self.assertFalse((self.root / "dashboard").exists())

        addresses = []
        for clicks in (1, 2):
            menu.Event(entries["Open Dashboard"], "clicked", dbus.String(""), dbus.UInt32(0))
            addresses = self.wait("the browser gets an address", lambda: (
                opened.exists() and len(text := opened.read_text().split()) == clicks and text),
                seconds=20)
        port = json.loads((self.root / "dashboard" / "service.json").read_text())["port"]
        self.assertEqual(addresses, [f"http://127.0.0.1:{port}/"] * 2)
        with socket.create_connection(("127.0.0.1", port), timeout=5) as page:
            page.sendall(f"GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
                         "Connection: close\r\n\r\n".encode())
            self.assertIn(b"200", page.recv(64))
        mounted.close()
        self.assertEqual(helper.wait(timeout=5), 0)

    def stop_dashboard(self):
        """The service exits without its record and then releases its lock."""
        directory = self.root / "dashboard"
        (directory / "service.json").unlink(missing_ok=True)
        if (path := directory / "service.lock").exists():
            with path.open("r") as lock:
                signal.alarm(10)
                fcntl.flock(lock, fcntl.LOCK_SH)
                signal.alarm(0)

    def test_without_a_session_bus_the_helper_gives_up(self):
        self.mount("projects")
        helper = self.helper(address="unix:path=" + str(self.root / "missing"))
        self.assertEqual(helper.wait(timeout=10), NO_DESKTOP)
        self.assertTrue(self.tray_lock_is_free())

    def test_a_headless_helper_leaves_the_icon_to_the_desktop(self):
        """A service or SSH login has the bus of the desktop, but no display."""
        watcher = self.watch()
        mounted = self.mount("projects")
        headless = self.helper(headless=True)
        self.wait("the headless helper exits", lambda: headless.poll() is not None)
        self.assertEqual(headless.returncode, NO_DESKTOP)
        self.assertEqual(watcher.items, [])

        desktop = self.helper()
        self.wait("an icon appears", lambda: watcher.items)
        mounted.close()
        self.assertEqual(desktop.wait(timeout=5), 0)

    def test_a_dead_session_bus_releases_the_icon(self):
        daemon = subprocess.Popen(
            ["dbus-daemon", "--session", "--nofork", "--print-address"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True)
        self.addCleanup(self.reap, daemon)
        address = daemon.stdout.readline().strip()
        old_bus = dbus.bus.BusConnection(address)
        old_bus.set_exit_on_disconnect(False)
        old_watcher = Watcher(old_bus, True)
        mounted = self.mount("projects")
        old = self.helper(address=address)
        self.wait("an icon on the old desktop", lambda: old_watcher.items)

        daemon.kill()
        self.wait("the helper of the old desktop exits", lambda: old.poll() is not None)
        # Not a refusal: the mount may start another helper.
        self.assertEqual(old.returncode, 1)
        self.assertTrue(self.tray_lock_is_free())

        watcher = self.watch()
        new = self.helper()
        self.wait("an icon on the new desktop", lambda: watcher.items)
        mounted.close()
        self.assertEqual(new.wait(timeout=5), 0)

    def test_without_a_mount_no_icon_stays(self):
        self.watch()
        helper = self.helper()
        self.wait("the helper exits", lambda: helper.poll() is not None)
        self.assertEqual(helper.returncode, 0)
        self.assertTrue(self.tray_lock_is_free())

    def test_stalled_bus_ends_with_the_last_mount(self):
        address = str(self.root / "bus")
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(address)
            listener.listen(1)
            listener.settimeout(5)
            mounted = self.mount("projects")
            helper = self.helper(address="unix:path=" + address)
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(10)
                self.assertTrue(connection.recv(256), "observe authentication")
                # Never answer. The helper must not keep the lock for good.
                self.assertIsNone(helper.poll())
                mounted.close()
                helper.wait(timeout=6)
                self.assertTrue(self.tray_lock_is_free())

    def test_stalled_watcher_ends_with_the_last_mount(self):
        watcher = self.watch(answers=False)
        mounted = self.mount("projects")
        helper = self.helper()
        self.wait("a registration that gets no answer", lambda: watcher.items)
        mounted.close()
        helper.wait(timeout=6)
        self.assertTrue(self.tray_lock_is_free())

    def test_stalled_removal_ends_although_a_mount_starts(self):
        """The mount must not reset the deadline of the removal."""
        mounted = self.mount("projects")
        # An unknown state never changes, so the icon needs no later update.
        (self.root / "mounts" / "projects.json").unlink()
        helper = self.helper()
        self.wait("the icon is complete", lambda: self.white_icon_of(helper))
        # The backend registers with this watcher and gets no answer.
        watcher = self.watch(answers=False)
        self.wait("a registration", lambda: watcher.items)

        mounted.close()
        self.wait("the removal starts", lambda: not self.has_menu_thread(helper))
        self.mount("next")
        self.assertIsNone(helper.poll())
        self.assertEqual(helper.wait(timeout=6), 1)
        self.assertTrue(self.tray_lock_is_free())

    @staticmethod
    def has_menu_thread(helper):
        """The backend ends this thread first when it removes an icon."""
        for name in Path(f"/proc/{helper.pid}/task").glob("*/comm"):
            try:
                if name.read_text().startswith("tray-icon-menu"):
                    return True
            except OSError:
                pass
        return False

    def white_icon_of(self, helper):
        if not self.has_menu_thread(helper):
            return None
        for name in self.bus.list_names():
            try:
                if not name.startswith(":") or self.bus.call_blocking(
                        "org.freedesktop.DBus", "/", "org.freedesktop.DBus",
                        "GetConnectionUnixProcessID", "s", (name,)) != helper.pid:
                    continue
                properties = dbus.Interface(self.bus.get_object(
                    name, "/StatusNotifierItem", introspect=False), dbus.PROPERTIES_IFACE)
                pixels = bytes(properties.Get(ITEM, "IconPixmap")[0][2])
            except dbus.DBusException:
                continue
            if b"\xf7\xf7\xf3" in pixels:
                return name
        return None

    def test_failed_mount_starts_no_helper(self):
        watcher = self.watch()
        env = dict(os.environ, STUDIOFS_CLIENT_ROOT=str(self.root), HOME=str(self.root))
        env.pop("STUDIOFS_DAEMON_MOUNT_POINT", None)
        result = subprocess.run(
            [str(BINARY), "mount", "uninitialized", str(self.root / "mnt"), "--foreground"],
            env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("format info not found", result.stderr)
        self.assertFalse((self.root / "tray").exists())
        self.assertEqual(watcher.items, [])


if __name__ == "__main__":
    unittest.main()
