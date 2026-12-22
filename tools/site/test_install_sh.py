"""Hermetic tests for site/install.sh. The installer itself must not need Python.

A local HTTP server plays GitHub Releases. Stub commands first on PATH play the host.
"""
import hashlib
import http.server
import io
import os
import shutil
import subprocess
import tarfile
import tempfile
import threading
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "site" / "install.sh"
VERSION = "0.3.1"


class Releases(http.server.ThreadingHTTPServer):
    def __init__(self, root):
        self.root = root
        self.requests = []
        super().__init__(("127.0.0.1", 0), Handler)


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requests.append(self.path)
        if self.path == "/releases/latest":
            self.send_response(302)
            self.send_header("Location", f"/releases/tag/v{VERSION}")
            self.end_headers()
            return
        if self.path.startswith("/releases/tag/"):
            body = b"<html>release page</html>"
        else:
            file = self.server.root / self.path.lstrip("/")
            if not file.is_file():
                self.send_error(404)
                return
            body = file.read_bytes()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def stub(directory, name, body):
    path = directory / name
    path.write_text("#!/bin/sh\n" + body + "\n")
    path.chmod(0o755)


@unittest.skipIf(os.name == "nt", "POSIX shell installer")
class InstallSh(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="studiofs-install-sh-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.home = self.tmp / "home"
        self.home.mkdir()
        self.stubs = self.tmp / "stubs"
        self.stubs.mkdir()
        self.server = Releases(self.tmp / "web")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.bin = self.home / ".local" / "bin"
        self.studiofs = self.bin / "studiofs"

    # Host doubles -----------------------------------------------------------------
    def linux(self, machine="x86_64", fuse="libfuse3.so.3", glibc="2.39", fusermount="3.14.0"):
        stub(self.stubs, "uname", f'[ "$1" = -m ] && echo {machine} || echo Linux')
        libs = f'echo "\t{fuse} (libc6,x86-64) => /usr/lib/{fuse}"' if fuse else "true"
        stub(self.stubs, "ldconfig", f'echo "1 libs found in cache"; {libs}')
        stub(self.stubs, "getconf", f'[ "$1" = GNU_LIBC_VERSION ] && echo "glibc {glibc}" || exit 1')
        if fusermount:
            stub(self.stubs, "fusermount3", f'echo "fusermount3 version: {fusermount}"')

    def macos(self, machine="arm64", arm64="1", macfuse="5.5.0"):
        stub(self.stubs, "uname", f'[ "$1" = -m ] && echo {machine} || echo Darwin')
        stub(self.stubs, "sysctl", f'[ "$2" = hw.optional.arm64 ] && echo {arm64} || exit 1')
        if macfuse:
            stub(self.stubs, "defaults", f'echo {macfuse}')
        else:
            stub(self.stubs, "defaults", 'echo "Domain does not exist" >&2; exit 1')

    def release(self, target, corrupt=False):
        name = f"studiofs-{VERSION}-{target}"
        program = f'#!/bin/sh\necho "studiofs {VERSION}"\n'.encode()
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
            for member, data, mode in ((f"{name}/studiofs", program, 0o755),
                                       (f"{name}/BUILD-INFO.json", b"{}", 0o644)):
                info = tarfile.TarInfo(member)
                info.size, info.mode = len(data), mode
                archive.addfile(info, io.BytesIO(data))
        data = buffer.getvalue()
        folder = self.tmp / "web" / "releases" / "download" / f"v{VERSION}"
        folder.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256(b"other" if corrupt else data).hexdigest()
        (folder / f"{name}.tar.gz").write_bytes(data)
        (folder / f"{name}.tar.gz.sha256").write_text(f"{digest}  {name}.tar.gz\n")
        return f"/releases/download/v{VERSION}/{name}.tar.gz"

    def run_installer(self, shell="/bin/bash", path_extra=(), system_path=("/usr/bin", "/bin"), script=SCRIPT):
        env = {
            "HOME": str(self.home),
            "SHELL": shell,
            "PATH": os.pathsep.join([str(self.stubs), *map(str, path_extra), *system_path]),
            "STUDIOFS_INSTALL_RELEASES": f"http://127.0.0.1:{self.server.server_port}/releases",
            "LC_ALL": "C",
        }
        return subprocess.run(["/bin/sh", str(script)], env=env, capture_output=True, text=True, timeout=60)

    def downloads(self):
        return [p for p in self.server.requests if "/download/" in p]

    def assertInstalled(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(self.studiofs.is_file())
        self.assertTrue(os.access(self.studiofs, os.X_OK))
        self.assertIn(f"studiofs {VERSION}", result.stdout)

    # Linux ------------------------------------------------------------------------
    def test_linux_abi3_installs_regular_package_and_adds_path_once(self):
        self.linux()
        archive = self.release("x86_64-linux-gnu")
        result = self.run_installer()
        self.assertInstalled(result)
        self.assertIn(archive, self.downloads())
        profile = (self.home / ".bashrc").read_text()
        self.assertEqual(profile.count('export PATH="$HOME/.local/bin:$PATH"'), 1)
        self.assertNotIn("  - FUSE", result.stdout)
        self.assertFalse(list(self.bin.glob(".studiofs*")))

        # A second run never downloads or touches the installed file.
        self.server.requests.clear()
        again = self.run_installer()
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertIn("already installed", again.stdout)
        self.assertIn("studiofs upgrade", again.stdout)
        self.assertEqual(self.downloads(), [])
        self.assertEqual((self.home / ".bashrc").read_text(), profile)

    def test_linux_abi4_installs_fuse4_package(self):
        self.linux(fuse="libfuse3.so.4", glibc="2.43", fusermount="3.18.2")
        archive = self.release("x86_64-linux-gnu-fuse4")
        self.assertInstalled(self.run_installer())
        self.assertIn(archive, self.downloads())

    def test_linux_arm64(self):
        self.linux(machine="aarch64")
        archive = self.release("aarch64-linux-gnu")
        self.assertInstalled(self.run_installer())
        self.assertIn(archive, self.downloads())

    def test_linux_without_libfuse_stops_before_download(self):
        self.linux(fuse=None, fusermount=None)
        self.release("x86_64-linux-gnu")
        result = self.run_installer()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("fuse3", result.stdout + result.stderr)
        self.assertEqual(self.downloads(), [])
        self.assertFalse(self.studiofs.exists())

    def test_linux_old_glibc_stops_before_download(self):
        self.linux(glibc="2.31")
        self.release("x86_64-linux-gnu")
        result = self.run_installer()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("glibc 2.34", result.stderr)
        self.assertEqual(self.downloads(), [])

    def test_linux_fusermount_versions(self):
        self.release("x86_64-linux-gnu")
        for version, report in (("3.10.2", False), ("3.10.1", True), ("4.0.0", True)):
            with self.subTest(version=version):
                self.linux(fusermount=version)
                result = self.run_installer()
                self.assertInstalled(result)
                self.studiofs.unlink()
                self.assertEqual("FUSE 3.10.2" in result.stdout, report, result.stdout)
                if report:
                    self.assertIn(f"FUSE 3.10.2 or a later 3.x release (found {version})", result.stdout)

    def test_linux_reports_the_readelf_that_the_updater_uses(self):
        # `studiofs upgrade` runs /usr/bin/readelf, so another copy on PATH does not count.
        self.linux()
        stub(self.stubs, "readelf", "true")
        self.release("x86_64-linux-gnu")
        script = self.tmp / "install.sh"
        readelf = self.tmp / "readelf"
        script.write_text(SCRIPT.read_text().replace("/usr/bin/readelf", f'"{readelf}"'))
        for present in (False, True):
            with self.subTest(present=present):
                if present:
                    stub(self.tmp, "readelf", "true")
                result = self.run_installer(script=script)
                self.assertInstalled(result)
                self.studiofs.unlink()
                self.assertEqual("binutils" in result.stdout, not present, result.stdout)

    def test_checksum_mismatch_installs_nothing(self):
        self.linux()
        self.release("x86_64-linux-gnu", corrupt=True)
        result = self.run_installer()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("checksum", result.stderr)
        self.assertFalse(self.studiofs.exists())

    def test_studiofs_elsewhere_on_path_counts_as_installed(self):
        self.linux()
        self.release("x86_64-linux-gnu")
        other = self.tmp / "other"
        other.mkdir()
        stub(other, "studiofs", f'echo "studiofs 0.3.0"')
        result = self.run_installer(path_extra=[other])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(str(other / "studiofs"), result.stdout)
        self.assertIn("studiofs upgrade", result.stdout)
        self.assertEqual(self.downloads(), [])
        self.assertFalse(self.studiofs.exists())

    def test_folder_already_on_path_leaves_profiles_alone(self):
        self.linux()
        self.release("x86_64-linux-gnu")
        self.bin.mkdir(parents=True)
        self.assertInstalled(self.run_installer(path_extra=[self.bin]))
        self.assertEqual(list(self.home.glob(".*rc")), [])

    def test_binary_that_appears_during_install_is_never_overwritten(self):
        # Another installer finishes while this one downloads: real tar, then a new file.
        self.linux()
        self.release("x86_64-linux-gnu")
        real_tar = shutil.which("tar")
        stub(self.stubs, "tar", f'"{real_tar}" "$@" && mkdir -p "$HOME/.local/bin" && '
                                f'printf other > "$HOME/.local/bin/studiofs"')
        result = self.run_installer()
        self.assertEqual(self.studiofs.read_text(), "other")
        self.assertIn("already installed", result.stdout + result.stderr)
        self.assertFalse(list(self.bin.glob(".studiofs*")))
        # The winning run may have stopped before PATH; this run finishes it.
        self.assertIn(".local/bin", (self.home / ".bashrc").read_text())

    def test_folder_without_hard_links_fails_instead_of_replacing(self):
        self.linux()
        self.release("x86_64-linux-gnu")
        stub(self.stubs, "ln", "exit 1")
        result = self.run_installer()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("hard links", result.stderr)
        self.assertFalse(self.studiofs.exists())
        self.assertFalse(list(self.bin.glob(".studiofs*")))

    def test_rerun_after_partial_install_finishes_path(self):
        # The binary is in place, but the profile update never happened.
        self.linux()
        self.release("x86_64-linux-gnu")
        self.bin.mkdir(parents=True)
        self.studiofs.write_text(f'#!/bin/sh\necho "studiofs {VERSION}"\n')
        self.studiofs.chmod(0o755)
        result = self.run_installer()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("already installed", result.stdout)
        self.assertIn(".local/bin", (self.home / ".bashrc").read_text())
        self.assertEqual(self.downloads(), [])

    def test_rerun_reports_existing_install_without_curl_or_tar(self):
        self.linux()
        self.bin.mkdir(parents=True)
        self.studiofs.write_text(f'#!/bin/sh\necho "studiofs {VERSION}"\n')
        self.studiofs.chmod(0o755)
        result = self.run_installer(path_extra=[self.bin], system_path=())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("already installed", result.stdout)
        self.assertIn("studiofs upgrade", result.stdout)

    def test_zsh_profile(self):
        self.linux()
        self.release("x86_64-linux-gnu")
        self.assertInstalled(self.run_installer(shell="/bin/zsh"))
        self.assertIn(".local/bin", (self.home / ".zshrc").read_text())

    # macOS ------------------------------------------------------------------------
    def test_macos_under_rosetta_selects_apple_silicon(self):
        self.macos(machine="x86_64", arm64="1")
        archive = self.release("aarch64-apple-darwin")
        result = self.run_installer(shell="/bin/zsh")
        self.assertInstalled(result)
        self.assertIn(archive, self.downloads())
        self.assertNotIn("macFUSE", result.stdout)

    def test_intel_mac_is_refused(self):
        self.macos(machine="x86_64", arm64="0")
        self.release("aarch64-apple-darwin")
        result = self.run_installer()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Apple silicon", result.stderr)
        self.assertEqual(self.downloads(), [])

    def test_missing_or_old_macfuse_is_reported_but_installed(self):
        for found in (None, "5.4.1", "6.0.0"):
            with self.subTest(macfuse=found):
                if self.studiofs.exists():
                    self.studiofs.unlink()
                self.macos(macfuse=found)
                self.release("aarch64-apple-darwin")
                result = self.run_installer(shell="/bin/zsh")
                self.assertInstalled(result)
                self.assertIn("macFUSE 5.5 or a later 5.x release", result.stdout)


if __name__ == "__main__":
    unittest.main()
