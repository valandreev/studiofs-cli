import json
import unittest
from pathlib import Path

if __package__:
    from . import linux_runtime
else:
    import linux_runtime


class RuntimeGateTests(unittest.TestCase):
    def test_rocky_images(self):
        for image, version in [("rockylinux:9", "9.9"), ("rockylinux/rockylinux:9.4", "9.4")]:
            linux_runtime.check_os(image, "rocky", version)
            with self.assertRaises(ValueError):
                linux_runtime.check_os(image, "rocky", "8.9")
        with self.assertRaises(ValueError):
            linux_runtime.check_os("rockylinux/rockylinux:9.4", "rocky", "9.9")

    def test_versions(self):
        self.assertEqual(linux_runtime.version_tuple("2.34"), linux_runtime.version_tuple("2.34.0"))
        for value in ("PRIVATE", "+2.1", "2", "2.34.0.1", "2.34x"):
            with self.assertRaises(ValueError):
                linux_runtime.version_tuple(value)

    def test_elf_requirements(self):
        variants = json.loads(Path(__file__).with_name("linux-packages.json").read_text())
        for abi in ("3", "4"):
            req = variants[abi]["linux"]
            header = "Machine: AArch64"
            dynamic = f"Shared library: [{req['fuse_soname']}]"
            fuse = "3.12" if abi == "4" else "3.0"
            versions = f"Name: GLIBC_2.34 Name: FUSE_{fuse} Flags: none"
            linux_runtime.check_elf(header, dynamic, versions, "aarch64", req)
            linux_runtime.check_elf(header, dynamic, versions.replace("2.34", "2.34.0")
                                    .replace(f"FUSE_{fuse}", f"FUSE_{fuse}.0"), "aarch64", req)
            for h, d, v in [
                ("X86-64", dynamic, versions),
                (header, "", versions),
                (header, dynamic + " Shared library: [libgtk-3.so.0]", versions),
                (header, dynamic, versions.replace(fuse, "3.0" if abi == "4" else "3.12")),
                (header, dynamic, versions + " Name: GLIBC_PRIVATE"),
                (header, dynamic, versions + " Name: FUSE_3.0bad"),
                (header, dynamic, versions + " Name: GLIBC_2.99"),
                (header, dynamic, versions + " Name: FUSE_3.99"),
                (header, dynamic, "Name: GLIBC_2.34"),
            ]:
                with self.assertRaises(ValueError):
                    linux_runtime.check_elf(h, d, v, "aarch64", req)

    def test_all_runtimes_gate_draft(self):
        workflow = (Path(__file__).parents[2] / ".github/workflows/release.yml").read_text()
        self.assertIn("needs: [build, linux-runtime, linux-transition]", workflow)
        for image in ("rockylinux/rockylinux:9.4", "rockylinux:9", "ubuntu:24.04", "ubuntu:26.04"):
            self.assertIn(image, workflow)
        self.assertIn("linux_runtime.py", workflow)


if __name__ == "__main__":
    unittest.main()
