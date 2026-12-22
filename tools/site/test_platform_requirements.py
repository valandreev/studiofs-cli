"""Installers and docs must repeat the minimums owned by tools/release/*.json."""
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def read(path):
    return (ROOT / path).read_text(encoding="utf-8")


class PlatformRequirements(unittest.TestCase):
    def setUp(self):
        self.linux = json.loads(read("tools/release/linux-packages.json"))
        self.components = json.loads(read("tools/release/platform-requirements.json"))

    def test_installers_use_the_owned_minimums(self):
        shell, powershell = read("site/install.sh"), read("site/install.ps1")
        for package in self.linux.values():
            linux = package["linux"]
            self.assertIn(f'fuse_min="{linux["fuse_min"]}" glibc_min="{linux["glibc_min"]}"', shell)
        self.assertIn(f'macfuse_min="{self.components["macfuse"]["min"]}"', shell)
        major, minor = self.components["winfsp"]["min"].split(".")
        self.assertIn(f"$winfspMajor = {major}; $winfspMinor = {minor}", powershell)
        self.assertIn(self.components["winfsp"]["release"], powershell)

    def test_installer_checks_the_readelf_that_the_updater_runs(self):
        self.assertIn('Command::new("/usr/bin/readelf")', read("crates/studiofs/src/cli/upgrade/package/linux.rs"))
        self.assertIn("[ ! -x /usr/bin/readelf ]", read("site/install.sh"))

    def test_docs_and_doctor_state_the_owned_minimums(self):
        winfsp, macfuse = self.components["winfsp"], self.components["macfuse"]
        guides = "docs/user-guide/{}/{}"
        expected = {
            "docs/releases.md": [f'{winfsp["release"]} (DLL version {winfsp["min"]})', macfuse["release"]],
            "crates/studiofs/src/cli/doctor/platform.rs":
                [f'{winfsp["release"]} (DLL version {winfsp["min"]})', macfuse["release"]],
            "site/index.html": [winfsp["release"], macfuse["release"]],
        }
        for language in ("en", "uk"):
            expected[guides.format(language, "03-capabilities-limits-and-requirements.md")] = [
                winfsp["release"], winfsp["min"], macfuse["release"]]
            expected[guides.format(language, "10-install-studiofs-on-windows.md")] = [winfsp["release"], winfsp["min"]]
            expected[guides.format(language, "11-install-studiofs-on-macos.md")] = [macfuse["release"]]
            expected[guides.format(language, "quick-start.md")] = [winfsp["release"], macfuse["release"]]
        linux = [f'`{p["linux"]["fuse_soname"]}`, FUSE ≥ {p["linux"]["fuse_min"]}, glibc ≥ {p["linux"]["glibc_min"]}'
                 for p in self.linux.values()]
        expected["docs/releases.md"] += linux
        for language in ("en", "uk"):
            for page in ("12-install-studiofs-on-linux.md", "32-upgrades-and-version-compatibility.md"):
                expected[guides.format(language, page)] = linux
        for path, values in expected.items():
            text = read(path).lower()
            for value in values:
                with self.subTest(path=path, value=value):
                    self.assertIn(value.lower(), text)


if __name__ == "__main__":
    unittest.main()
