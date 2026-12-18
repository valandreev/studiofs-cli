"""Offline installer fixtures. All writes stay under the checkout's target/."""
import hashlib
import io
import json
import multiprocessing
import os
import platform
import shutil
import subprocess
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

if __package__:
    from . import install_cli as cli
else:
    import install_cli as cli

TOOLS = Path(__file__).resolve().parents[1]
MATRIX = json.loads((TOOLS / "release/linux-packages.json").read_text())


def digest(data):
    return hashlib.sha256(data).hexdigest()


class PackageFixture(unittest.TestCase):
    def setUp(self):
        target = TOOLS.parent / "target"
        target.mkdir(exist_ok=True)
        tmp = tempfile.TemporaryDirectory(dir=target)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.dest = self.root / "studiofs"
        self.old = b"#!/bin/sh\necho studiofs 0.3.0\n"
        self.dest.write_bytes(self.old)
        self.dest.chmod(0o755)

    def package(self, abi="4", arch="x86_64", binary=b"#!/bin/sh\necho studiofs 0.3.1\n",
                system="Linux", duplicate=False, release="0.3.1", **changes):
        suffix = {"Linux": "unknown-linux-gnu", "Darwin": "apple-darwin",
                  "Windows": "pc-windows-msvc"}[system]
        target = arch + "-" + suffix
        root = f"studiofs-{release}-" + target.replace("-unknown-", "-").removesuffix("-msvc")
        info = dict(version=release, target=target, binary_sha256=digest(binary))
        if system == "Linux":
            root += MATRIX[abi]["suffix"]
            info["linux"] = MATRIX[abi]["linux"]
        info.update(changes)
        manifest = json.dumps(info).encode()
        if system == "Windows":
            path = self.root / (root + ".zip")
            with zipfile.ZipFile(path, "w") as z:
                z.writestr(root + "/studiofs.exe", binary)
                z.writestr(root + "/BUILD-INFO.json", manifest)
        else:
            path = self.root / (root + ".tar.gz")
            with tarfile.open(path, "w:gz") as tar:
                for name, data in [("studiofs", binary)] * (1 + duplicate) + [("BUILD-INFO.json", manifest)]:
                    entry = tarfile.TarInfo(root + "/" + name)
                    entry.size = len(data)
                    tar.addfile(entry, io.BytesIO(data))
        Path(str(path) + ".sha256").write_text(f"{digest(path.read_bytes())}  {path.name}\n")
        return path


def concurrent_install(root, approved, version, ready, resume):
    replace = os.replace

    def pause_before_replace(stage, destination):
        ready.set()
        if not resume.wait(20):
            raise TimeoutError("activation was never released")
        replace(stage, destination)

    with patch.object(cli.platform, "system", return_value="Linux"), \
            patch.object(cli, "host", return_value=("Linux", "x86_64", "4")), \
            patch.object(cli, "check_image"), \
            patch.object(cli, "output", side_effect=["studiofs 0.3.0", "studiofs " + version]), \
            patch.object(os, "replace", pause_before_replace if ready else replace):
        try:
            cli.install(root, approved, root, version)
        except ValueError as error:
            if ready or "another installer" not in str(error):
                raise
            raise SystemExit(2) from None


class Installer(PackageFixture):
    @unittest.skipIf(os.name == "nt", "Unix advisory lock")
    def test_activation_uses_writable_regular_lock_without_following_links(self):
        import fcntl
        import stat

        flock = fcntl.flock

        def require_writable(fd, mode):
            self.assertTrue(stat.S_ISREG(os.fstat(fd).st_mode))
            self.assertEqual(fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE, os.O_RDWR)
            flock(fd, mode)

        with patch.object(fcntl, "flock", require_writable), cli.activation_lock(self.root):
            with self.assertRaisesRegex(ValueError, "another installer"), cli.activation_lock(self.root):
                self.fail("second lock acquired")
        lock = self.root / ".studiofs-install.lock"
        lock.unlink()
        lock.symlink_to(self.dest)
        with self.assertRaises((ValueError, OSError)), cli.activation_lock(self.root):
            self.fail("followed a symlink")
        self.assertEqual(self.dest.read_bytes(), self.old)

    def test_concurrent_approved_replacements(self):
        self.package(binary=b"older")
        self.package(binary=b"newer", release="0.3.2")
        ctx = multiprocessing.get_context("spawn")
        ready, resume = ctx.Event(), ctx.Event()
        args = (self.root, digest(self.old))
        older = ctx.Process(target=concurrent_install, args=(*args, "0.3.1", ready, resume))
        newer = ctx.Process(target=concurrent_install, args=(*args, "0.3.2", None, None))
        older.start()
        try:
            self.assertTrue(ready.wait(10))
            newer.start()
            newer.join(10)
        finally:
            resume.set()
            for child in (older, newer):
                if child.pid:
                    child.join(5)
                    if child.is_alive():
                        child.kill()
                        child.join(5)
        self.assertEqual(older.exitcode, 0)
        self.assertEqual(newer.exitcode, 2, "both installers replaced the same approved file")
        self.assertEqual(self.dest.read_bytes(), b"older")
        self.assertFalse(list(self.root.glob(".studiofs-install-*")))

    @unittest.skipIf(os.name == "nt", "POSIX executable fixture")
    def test_refuse_downgrade_and_unknown_executable(self):
        self.package()
        with patch.object(cli, "host", return_value=("Linux", "x86_64", "4")), \
                patch.object(cli, "check_image"):
            for message in ("studiofs 0.3.2", "another tool"):
                data = f"#!/bin/sh\necho {message}\n".encode()
                self.dest.write_bytes(data)
                with self.assertRaisesRegex(ValueError, "existing"):
                    self.install(digest(data))
                self.assertEqual(self.dest.read_bytes(), data)

    @patch.object(platform, "system", return_value="Linux")
    def test_source_transition(self, _system):
        self.package()
        with patch.object(cli, "host", return_value=("Linux", "x86_64", "4")), patch.object(cli, "check_image"):
            for suffix in ("12-dirty (abcd1234)", "unknown (unknown)"):
                self.dest.write_bytes(self.old)
                with patch.object(cli, "output", side_effect=["studiofs 0.3.0-dev." + suffix, "studiofs 0.3.1"]):
                    self.install(digest(self.old))
            for banner in ("0.3.0-dev.fake", "0.3.1-dev.1 (abcd1234)", "0.3.2"):
                self.dest.write_bytes(self.old)
                with patch.object(cli, "output", return_value="studiofs " + banner), self.assertRaises(ValueError):
                    self.install(digest(self.old))
                self.assertEqual(self.dest.read_bytes(), self.old)
            with patch.object(cli, "output", side_effect=["studiofs 0.3.0", "studiofs 0.3.1-dev.1 (abcd1234)"]), \
                    self.assertRaisesRegex(ValueError, "wrong executable version"):
                self.install(digest(self.old))
            self.assertEqual(self.dest.read_bytes(), self.old)
            with patch.object(cli, "output", side_effect=OSError), self.assertRaisesRegex(ValueError, "separate"):
                self.install(digest(self.old))

    @patch.object(platform, "system", return_value="Linux")
    def test_activation(self, _system):
        self.package()
        with patch.object(cli, "host", return_value=("Linux", "x86_64", "4")), patch.object(cli, "check_image"), \
                patch.object(cli, "output", side_effect=["studiofs 0.3.0", "studiofs 0.3.1"] * 2):
            with patch.object(os, "replace", side_effect=PermissionError), self.assertRaisesRegex(ValueError, "unmount"):
                self.install(digest(self.old))
            with patch.object(tempfile.TemporaryDirectory, "cleanup", side_effect=PermissionError), \
                    patch.object(shutil, "which", return_value=str(self.root / "other")), \
                    patch.object(cli.sys, "stderr", new_callable=io.StringIO) as warnings:
                self.install(digest(self.old))
                self.assertIn("cleanup", warnings.getvalue())
                self.assertIn("PATH", warnings.getvalue())

    def test_windows_loader(self):
        with patch.object(platform, "system", return_value="Windows"), patch.object(
                subprocess, "check_output", side_effect=subprocess.CalledProcessError(0xC0000135, "studiofs")), \
                self.assertRaisesRegex(ValueError, "Visual C"):
            cli.output("studiofs", "--version")

    def test_emulation(self):
        def detect(handle, process, native):
            process._obj.value = 0x8664
            native._obj.value = 0xaa64
            return True
        with patch.object(cli.ctypes, "windll", create=True) as dll, patch.object(platform, "system", return_value="Windows"), \
                patch.object(platform, "machine", return_value="AMD64"), patch.object(cli, "windows_requirements"), \
                patch.object(platform, "python_compiler", return_value="MSC (AMD64)"):
            dll.kernel32.IsWow64Process2.side_effect = detect
            with self.assertRaisesRegex(ValueError, "native"):
                cli.host(None)

    def test_native_python_matches_windows(self):
        def detect(handle, process, native):
            process._obj.value = 0
            native._obj.value = machine
            return True
        with patch.object(cli.ctypes, "windll", create=True) as dll:
            dll.kernel32.IsWow64Process2.side_effect = detect
            for machine, platform_tag, arch in [(0xaa64, "win-arm64", "aarch64"),
                                                (0x8664, "win-amd64", "x86_64")]:
                with patch("sysconfig.get_platform", return_value=platform_tag):
                    self.assertEqual(cli.windows_arch(), arch)
            machine = 0xaa64
            with patch("sysconfig.get_platform", return_value="win-amd64"), self.assertRaisesRegex(
                    ValueError, "native"):
                cli.windows_arch()

    def test_zip_and_redirect(self):
        for duplicate in (True, False):
            data = io.BytesIO()
            with zipfile.ZipFile(data, "w") as archive:
                archive.writestr("root/BUILD-INFO.json", "{}")
                entry = zipfile.ZipInfo("root/studiofs.exe")
                if duplicate:
                    archive.writestr(entry.filename, "first")
                else:
                    entry.external_attr = 0o120777 << 16
                with self.assertWarns(UserWarning) if duplicate else self.subTest(link=True):
                    archive.writestr(entry, "second")
            with self.assertRaisesRegex(ValueError, "ZIP"):
                cli.unpack(data.getvalue(), "root", "studiofs.exe")
        request = cli.urllib.request.Request("https://github.com/test")
        redirect = cli.ReleaseRedirect().redirect_request
        for domain in ("objects.githubusercontent.com.evil.invalid", "github.com"):
            with self.assertRaisesRegex(ValueError, "redirect"):
                redirect(request, None, 302, "", {}, f"https://{domain}/github-production-release-asset/x")

    def test_selection(self):
        for distro, version, abi in [("ubuntu", "24.04", "3"), ("rocky", "9.4", "3"),
                                     ("rocky", "9.10", "3"), ("ubuntu", "26.04", "4")]:
            self.assertEqual(cli.select_abi(distro, version, None), abi)
            self.assertEqual(cli.select_abi(distro, version, "[libfuse3.so.4]"), "4")
        for needed in ["", "[libfuse3.so.3] [libfuse3.so.4]", "[libfuse3.so.2]"]:
            with self.assertRaises(ValueError):
                cli.select_abi("ubuntu", "26.04", needed)
        with self.assertRaises(ValueError):
            cli.select_abi("rocky", "9.3", None)

    def test_stable(self):
        releases = [dict(tag_name="v" + v, draft=False, prerelease=False)
                    for v in ("0.3.1", "0.3.10", "0.3.9", "0.4.0-beta", "0.4.1", "0.5.0")]
        releases[-1]["draft"] = releases[-2]["prerelease"] = True
        with patch.object(cli, "fetch", return_value=json.dumps(releases).encode()):
            self.assertEqual(cli.latest()["tag_name"], "v0.3.10")

    def install(self, expected=None):
        cli.install(self.root, expected, self.root, "0.3.1")

    @unittest.skipIf(os.name == "nt", "POSIX executable fixture")
    def test_fresh_rerun_and_transition(self):
        for abi in MATRIX:
            self.package(abi)
            with patch.object(cli, "host", return_value=("Linux", "x86_64", abi)), \
                    patch.object(cli, "check_image"):
                self.dest.unlink()
                self.install()
                installed = self.dest.read_bytes()
                self.install()
                self.dest.write_bytes(self.old)
                self.install(digest(self.old))
                self.assertEqual(self.dest.read_bytes(), installed)
                self.assertEqual(subprocess.check_output([self.dest, "--version"]), b"studiofs 0.3.1\n")

    @unittest.skipIf(os.name == "nt", "POSIX executable fixture")
    def test_preservation(self):
        with patch.object(cli, "host", return_value=("Linux", "x86_64", "4")), \
                patch.object(cli, "check_image"):
            for changes, reason in [({"abi": "3"}, "fuse4"), ({"target": "wrong"}, "target"),
                                    ({"version": "0.3.2"}, "version"), ({"linux": MATRIX["3"]["linux"]}, "linux"),
                                    ({"binary_sha256": "0"*64}, "binary_sha256"),
                                    ({"duplicate": True}, "member"),
                                    ({"binary": b"#!/bin/sh\necho studiofs 0.3.10\n"}, "version")]:
                self.package(**changes)
                with self.assertRaisesRegex((ValueError, OSError), reason):
                    self.install(digest(self.old))
                self.assertEqual(self.dest.read_bytes(), self.old)
            path = self.package()
            path.write_bytes(b"corrupt")
            with self.assertRaisesRegex(ValueError, "checksum"):
                self.install(digest(self.old))
            self.package()
            with self.assertRaisesRegex(ValueError, "existing"):
                self.install()
            with patch.object(os, "replace", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
                self.install(digest(self.old))
            self.assertEqual(self.dest.read_bytes(), self.old)
            self.dest.unlink()
            self.dest.symlink_to(path)
            with self.assertRaises(ValueError):
                self.install(digest(path.read_bytes()))

    def test_windows_and_mac_packages(self):
        for system, arch, image in [
            ("Windows", "x86_64", b"MZ" + bytes(58) + b"\x40\0\0\0PE\0\0\x64\x86"),
            ("Windows", "aarch64", b"MZ" + bytes(58) + b"\x40\0\0\0PE\0\0\x64\xaa"),
            ("Darwin", "aarch64", bytes.fromhex("cffaedfe0c000001")),
        ]:
            self.package(system=system, arch=arch, binary=image)
            destination = self.root / ("studiofs.exe" if system == "Windows" else "studiofs")
            destination.unlink(missing_ok=True)
            with patch.object(platform, "system", return_value=system), \
                    patch.object(cli, "host", return_value=(system, arch, None)), \
                    patch.object(cli, "output", return_value="studiofs 0.3.1"):
                self.install()
                self.install()
                self.assertEqual(destination.read_bytes(), image)

    def test_windows_and_mac_architecture(self):
        self.dest.unlink()
        for system, arch in [("Windows", "x86_64"), ("Windows", "aarch64"), ("Darwin", "aarch64")]:
            self.package(system=system, arch=arch, binary=b"wrong machine")
            with patch.object(platform, "system", return_value=system), \
                    patch.object(cli, "host", return_value=(system, arch, None)), \
                    self.assertRaisesRegex(ValueError, "architecture"):
                self.install()

    @patch.object(cli, "windows_system_directory", return_value=Path("C:/Windows/System32"))
    def test_windows_runtimes(self, directory):
        with patch.object(cli.ctypes, "WinDLL", create=True, side_effect=OSError) as load, self.assertRaisesRegex(
                ValueError, "Visual C"):
            cli.windows_requirements("aarch64")
        load.assert_called_once_with(str(directory.return_value / "vcruntime140.dll"), winmode=0x800)
        with patch.object(cli.ctypes, "WinDLL", create=True), patch.object(Path, "is_file", return_value=False), \
                self.assertRaisesRegex(ValueError, "WinFsp"):
            cli.windows_requirements("x86_64")

    def test_linux_library_minimum(self):
        with patch.object(cli.ctypes, "CDLL") as library:
            library.return_value.fuse_pkgversion.return_value = b"3.10.1"
            with self.assertRaisesRegex(ValueError, "3.10.2"):
                cli.check_fuse(MATRIX["3"]["linux"])
            library.side_effect = OSError
            with self.assertRaisesRegex(ValueError, "libfuse3.so.4"):
                cli.check_fuse(MATRIX["4"]["linux"])

    @unittest.skipIf(os.name == "nt", "POSIX executable fixture")
    def test_official_download(self):
        path = self.package()
        files = {p.name: p.read_bytes() for p in (path, Path(str(path) + ".sha256"))}
        release = dict(tag_name="v0.3.1", assets=[dict(name=name, browser_download_url="unused") for name in files])
        self.dest.unlink()

        def download(url, limit):
            self.assertTrue(url.startswith("https://github.com/valandreev/studiofs-cli/releases/download/v0.3.1/"))
            return files[url.split("/")[-1]]
        with patch.object(cli, "host", return_value=("Linux", "x86_64", "4")), \
                patch.object(cli, "check_image"), patch.object(cli, "latest", return_value=release), \
                patch.object(cli, "fetch", side_effect=download):
            cli.install(self.root, None, None, None)
            release["assets"].pop()
            with self.assertRaisesRegex(ValueError, "missing"):
                cli.install(self.root, None, None, None)

    def test_missing_prerequisites(self):
        with patch.object(platform, "machine", return_value="arm64"), \
                patch.object(platform, "system", return_value="Darwin"), \
                patch.object(Path, "is_file", return_value=False), self.assertRaisesRegex(ValueError, "macFUSE"):
            cli.host(None)
        with patch.object(platform, "system", return_value="Linux"), \
                patch.object(platform, "machine", return_value="x86_64"), \
                patch.object(shutil, "which", return_value=None), self.assertRaisesRegex(ValueError, "fuse3"):
            cli.host(None)

    @unittest.skipUnless(platform.system() == "Linux" and shutil.which("cc") and
                         Path("/usr/include/fuse3/fuse.h").exists() and
                         'VERSION_ID="26.04"' in Path("/etc/os-release").read_text(),
                         "needs Ubuntu 26.04 and libfuse3-dev")
    def test_shell_real_abi4(self):
        def build(version):
            source = f'''#include <stdio.h>
extern void *fuse_loop_cfg_create(void);
int main(void) {{ if (!fuse_loop_cfg_create()) return 1; puts("studiofs {version}"); }}'''
            subprocess.run(["cc", "-x", "c", "-", "-lfuse3", "-o", self.dest],
                           input=source, text=True, check=True)
            return self.dest.read_bytes()

        candidate = build("0.3.1")
        old = build("0.3.0")
        path = self.package(arch=platform.machine(), binary=candidate)
        command = ["sh", TOOLS / "install.sh", "--dir", self.root, "--assets", self.root,
                   "--version", "0.3.1"]
        upgrade = command + ["--replace-sha256", digest(old)]
        path.write_bytes(b"broken")
        failure = subprocess.run(upgrade, capture_output=True, text=True)
        self.assertNotEqual(failure.returncode, 0)
        self.assertIn("checksum", failure.stderr)
        self.assertEqual(self.dest.read_bytes(), old)
        self.assertEqual(subprocess.check_output([self.dest, "--version"]), b"studiofs 0.3.0\n")
        for data, reason in [
            (candidate.replace(b"libfuse3.so.4", b"libfuse3.so.3"), "SONAME"),
            (candidate.replace(b"FUSE_3.12", b"FUSE_3.99"), "FUSE"),
            (candidate.replace(b"GLIBC_2.34", b"GLIBC_2.99"), "GLIBC"),
            (candidate[:18] + b"\x03\x00" + candidate[20:], "architecture"),
        ]:
            self.package(arch=platform.machine(), binary=data)
            failure = subprocess.run(upgrade, capture_output=True, text=True)
            self.assertNotEqual(failure.returncode, 0)
            self.assertIn(reason, failure.stderr)
            self.assertEqual(self.dest.read_bytes(), old)
            self.assertEqual(subprocess.check_output([self.dest, "--version"]), b"studiofs 0.3.0\n")
        self.package(arch=platform.machine(), binary=candidate)
        for mode, args in [("upgrade", upgrade), ("fresh", command), ("rerun", command)]:
            if mode == "fresh":
                self.dest.unlink()
            subprocess.run(args, check=True)
            self.assertEqual(self.dest.read_bytes(), candidate)
            self.assertEqual(subprocess.check_output([self.dest, "--version"]), b"studiofs 0.3.1\n")
