"""Native tests for site/install.ps1. Run on Windows x64 with Rust (CI: windows-installer.yml).

The tests change the current user's Path in HKCU and restore it afterwards.
"""
import hashlib
import http.server
import io
import os
import shutil
import subprocess
import tempfile
import threading
import unittest
import zipfile
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "site" / "install.ps1"
VERSION = "0.3.1"
TARGET = "x86_64-pc-windows"

if __package__:
    from .test_install_sh import Releases
else:
    from test_install_sh import Releases


@unittest.skipUnless(os.name == "nt", "requires Windows")
class Ps1Fixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = Path(tempfile.mkdtemp(prefix="studiofs-install-ps1-build-"))
        program = cls.build / "studiofs.exe"
        subprocess.run(["rustc", "--crate-name", "studiofs", "-", "-o", str(program)],
                       input=f'fn main() {{ println!("studiofs {VERSION}"); }}', text=True, check=True)
        cls.program = program.read_bytes()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.build, ignore_errors=True)

    def release(self, corrupt=False):
        name = f"studiofs-{VERSION}-{TARGET}"
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr(f"{name}/studiofs.exe", self.program)
            archive.writestr(f"{name}/BUILD-INFO.json", "{}")
        data = buffer.getvalue()
        folder = self.tmp / "web" / "releases" / "download" / f"v{VERSION}"
        folder.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256(b"other" if corrupt else data).hexdigest()
        (folder / f"{name}.zip").write_bytes(data)
        (folder / f"{name}.zip.sha256").write_text(f"{digest}  {name}.zip\n", newline="\n")


@unittest.skipUnless(os.name == "nt", "requires Windows")
class InstallPs1(Ps1Fixture):
    def setUp(self):
        import winreg

        self.tmp = Path(tempfile.mkdtemp(prefix="studiofs-install-ps1-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.local = self.tmp / "Local AppData"
        self.local.mkdir()
        self.installed = self.local / "Programs" / "StudioFS" / "studiofs.exe"
        self.server = Releases(self.tmp / "web")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment", 0, winreg.KEY_READ) as key:
            try:
                saved = winreg.QueryValueEx(key, "Path")
            except FileNotFoundError:
                saved = None

        def restore():
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment", 0, winreg.KEY_SET_VALUE) as key:
                if saved is None:
                    try:
                        winreg.DeleteValue(key, "Path")
                    except FileNotFoundError:
                        pass
                else:
                    winreg.SetValueEx(key, "Path", 0, saved[1], saved[0])
        self.addCleanup(restore)
        self.restore_user_path = restore

    def user_path(self):
        import winreg

        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment", 0, winreg.KEY_READ) as key:
            return winreg.QueryValueEx(key, "Path")

    def signal_variables(self):
        import winreg

        names = []
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment", 0, winreg.KEY_READ) as key:
            index = 0
            while True:
                try:
                    name = winreg.EnumValue(key, index)[0]
                except OSError:
                    return names
                if name.upper().startswith("STUDIOFS_INSTALLER"):
                    names.append(name)
                index += 1

    def run_installer(self, shell="powershell", hide_winfsp=False):
        env = dict(os.environ)
        env["LOCALAPPDATA"] = str(self.local)
        env["STUDIOFS_INSTALL_RELEASES"] = f"http://127.0.0.1:{self.server.server_port}/releases"
        if hide_winfsp:
            # Hide WinFsp only from this child process.
            env["ProgramFiles"] = env["ProgramFiles(x86)"] = str(self.tmp)
        command = [shell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", str(SCRIPT)]
        return subprocess.run(command, env=env, capture_output=True, text=True, timeout=120)

    def downloads(self):
        return [p for p in self.server.requests if "/download/" in p]

    def test_fresh_install_reports_missing_winfsp_then_refuses_second_run(self):
        for shell in ("powershell", "pwsh"):
            with self.subTest(shell=shell):
                if not shutil.which(shell):
                    self.skipTest(f"{shell} is not installed")
                if self.installed.exists():
                    self.installed.unlink()
                # Each shell must add Path itself, so its broadcast and cleanup really run.
                self.restore_user_path()
                self.release()
                signals_before = self.signal_variables()
                result = self.run_installer(shell, hide_winfsp=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(self.installed.read_bytes(), self.program)
                self.assertIn("WinFsp 2026", result.stdout)
                value, kind = self.user_path()
                self.assertIn(str(self.installed.parent), value.split(";"))
                import winreg
                self.assertEqual(kind, winreg.REG_EXPAND_SZ)
                # Compare with the state before, so leftovers from older runs do not matter.
                self.assertEqual(self.signal_variables(), signals_before)

                self.server.requests.clear()
                again = self.run_installer(shell)
                self.assertEqual(again.returncode, 0, again.stderr)
                self.assertIn("already installed", again.stdout)
                self.assertIn("studiofs upgrade", again.stdout)
                self.assertEqual(self.downloads(), [])
                self.assertEqual(self.user_path()[0].split(";").count(str(self.installed.parent)), 1)

    def test_with_prerequisites_the_program_starts(self):
        winfsp = [Path(os.environ.get(k, "")) / "WinFsp/bin/winfsp-x64.dll" for k in ("ProgramFiles(x86)", "ProgramFiles")]
        if not any(p.is_file() for p in winfsp):
            self.skipTest("WinFsp is not installed")
        self.release()
        result = self.run_installer()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("Missing components", result.stdout)
        self.assertIn(f"studiofs {VERSION} is ready", result.stdout)

    def test_rerun_after_partial_install_finishes_path(self):
        # The program is in place, but the Path update never happened.
        self.release()
        self.installed.parent.mkdir(parents=True)
        self.installed.write_bytes(self.program)
        result = self.run_installer()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("already installed", result.stdout)
        self.assertIn(str(self.installed.parent), self.user_path()[0].split(";"))
        self.assertEqual(self.downloads(), [])

    def test_checksum_mismatch_installs_nothing(self):
        self.release(corrupt=True)
        result = self.run_installer()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("checksum", result.stdout + result.stderr)
        self.assertFalse(self.installed.exists())


@unittest.skipUnless(os.name == "nt", "requires Windows")
class WinFspThreshold(Ps1Fixture):
    """Fixture DLLs with real version resources. The user Path is never written."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="studiofs-install-ps1-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.local = self.tmp / "Local AppData"
        self.local.mkdir()
        self.server = Releases(self.tmp / "web")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.release()

    def dll(self, path, version):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.unlink(missing_ok=True)
        source = f'[assembly: System.Reflection.AssemblyFileVersion("{version}.0.0")] public class Fixture {{}}'
        subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command",
                        f"Add-Type -TypeDefinition '{source}' -OutputAssembly '{path}'"],
                       check=True, capture_output=True, timeout=60)

    def report(self):
        script = SCRIPT.read_text(encoding="utf-8")
        body, call, _ = script.rpartition("\nInstall-StudioFS")
        self.assertTrue(call)
        harness = self.tmp / "harness.ps1"
        harness.write_text(body + "\nfunction Add-StudioFSToPath([string]$dir) {}\nInstall-StudioFS\n")
        (self.local / "Programs" / "StudioFS" / "studiofs.exe").unlink(missing_ok=True)
        env = dict(os.environ)
        env["LOCALAPPDATA"] = str(self.local)
        env["STUDIOFS_INSTALL_RELEASES"] = f"http://127.0.0.1:{self.server.server_port}/releases"
        env["PROGRAMFILES(X86)"] = str(self.tmp / "x86")
        env["PROGRAMFILES"] = str(self.tmp / "native")
        shell = shutil.which("powershell")
        env["PATH"] = str(Path(env["SYSTEMROOT"]) / "System32")  # Hide an installed studiofs.
        result = subprocess.run([shell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                                 "-File", str(harness)], env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout

    def test_version_thresholds(self):
        installed = self.tmp / "x86" / "WinFsp" / "bin" / "winfsp-x64.dll"
        for version, accepted in (("2.1", False), ("2.2", True), ("2.3", True), ("3.0", False)):
            with self.subTest(version=version):
                self.dll(installed, version)
                output = self.report()
                if accepted:
                    self.assertNotIn("WinFsp 2026", output)
                else:
                    self.assertIn("WinFsp 2026 (DLL version 2.2) or a later 2.x release", output)
                    self.assertIn(f"found {version}", output)

    def test_dll_that_studiofs_loads_first_is_the_one_checked(self):
        # StudioFS prefers a DLL beside its executable over the installed package.
        self.dll(self.tmp / "x86" / "WinFsp" / "bin" / "winfsp-x64.dll", "2.2")
        self.dll(self.local / "Programs" / "StudioFS" / "winfsp-x64.dll", "2.0")
        self.assertIn("found 2.0", self.report())


if __name__ == "__main__":
    unittest.main()
