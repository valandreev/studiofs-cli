"""Native PowerShell and ZIP checks. Run on a Windows x64 host with Rust and WinFsp."""
import os
import subprocess
import unittest

if __package__:
    from . import test_install_cli as fixtures
else:
    import test_install_cli as fixtures


@unittest.skipUnless(os.name == "nt", "requires Windows")
class WindowsInstaller(fixtures.PackageFixture):
    def test_powershell(self):
        directory = self.root / "user bin"
        installed = directory / "studiofs.exe"
        program = self.root / "version.exe"
        subprocess.run(["rustc", "--crate-name", "version", "-", "-o", program],
                       input='fn main() { println!("studiofs 0.3.1"); }', text=True, check=True)
        binary = program.read_bytes()
        package = self.package(system="Windows", binary=binary)
        command = ["pwsh", "-NoProfile", "-NonInteractive", "-File", fixtures.TOOLS / "install.ps1",
                   "-InstallDir", directory, "-Version", "0.3.1", "-Assets", self.root]

        def reject(reason, env=None):
            result = subprocess.run(command, capture_output=True, text=True, timeout=45, env=env)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(reason, result.stderr)
            self.assertFalse(list(directory.glob(".studiofs-install-*")))

        # Hide WinFsp only from the child process. Leave system libraries intact.
        hidden = dict(os.environ)
        for key in ("ProgramFiles", "ProgramFiles(x86)"):
            hidden[key] = str(self.root)
        reject("Install WinFsp", hidden)
        self.assertFalse(directory.exists())
        for _ in range(2):
            subprocess.run(command, check=True, timeout=45)
            self.assertFalse(list(directory.glob(".studiofs-install-*")))
            self.assertEqual(installed.read_bytes(), binary)
            self.assertEqual(subprocess.check_output([installed, "--version"], text=True).strip(),
                             "studiofs 0.3.1")
        package.write_bytes(b"corrupt")
        reject("checksum")
        self.assertEqual(installed.read_bytes(), binary)
        # An ARM64 image with a correct checksum must fail before it is run.
        installed.unlink()
        offset = int.from_bytes(binary[60:64], "little") + 4
        self.assertEqual(binary[offset:offset + 2], bytes.fromhex("6486"))
        wrong = binary[:offset] + bytes.fromhex("64aa") + binary[offset + 2:]
        self.package(system="Windows", binary=wrong)
        reject("architecture")
        self.assertFalse(installed.exists())
