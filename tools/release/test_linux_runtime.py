import json
import unittest
from pathlib import Path

if __package__:
    from . import linux_runtime
else:
    import linux_runtime


class RuntimeGateTests(unittest.TestCase):
    def test_elf_requirements(self):
        variants = json.loads(Path(__file__).with_name("linux-packages.json").read_text())
        for abi in ("3", "4"):
            req = variants[abi]["linux"]
            header = "Machine: AArch64"
            dynamic = f"Shared library: [{req['fuse_soname']}]"
            fuse = "3.12" if abi == "4" else "3.0"
            versions = f"Name: GLIBC_2.34 Name: FUSE_{fuse} Flags: none"
            linux_runtime.check_elf(header, dynamic, versions, "aarch64", req)
            for h, d, v in [
                ("X86-64", dynamic, versions),
                (header, "", versions),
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
