import unittest

from qa_fixture import check_rust


class RustToolchainTest(unittest.TestCase):
    def test_accepts_the_minimum_and_newer_versions(self):
        for version in ("1.95.0", "1.100.1", "2.0.0"):
            check_rust(f"rustc {version} (abc 2026-01-01)\nhost: x", f"cargo {version} (abc 2026-01-01)", "1.95")

    def test_rejects_old_mismatched_and_unstable_toolchains(self):
        for rust, cargo in (("1.94.1", "1.94.1"), ("1.100.1", "1.95.0"), ("1.101.0-nightly", "1.101.0-nightly")):
            with self.subTest(rust=rust, cargo=cargo), self.assertRaises(ValueError):
                check_rust(f"rustc {rust} (abc 2026-01-01)", f"cargo {cargo} (abc 2026-01-01)", "1.95")


if __name__ == "__main__":
    unittest.main()
