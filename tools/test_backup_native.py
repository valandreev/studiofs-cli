"""Local controls for the offline native smoke checker."""
import tempfile
import unittest
from pathlib import Path

import backup_native as smoke


class Smoke(unittest.TestCase):
    def test_recovery_oracle(self):
        with tempfile.TemporaryDirectory(dir="target") as tmp:
            root = Path(tmp)
            for name in ("empty", "after-checkpoint", "collision", "reborn"):
                (root / name).mkdir()
            (root / ".studiofs-backup").write_bytes(bytes(16))
            (root / "side").write_bytes(bytes([40]) * 4 + bytes(4) + bytes([41]) * 4 + bytes(4))
            with (root / "media").open("wb") as stream:
                for i in range(60, 76):
                    stream.write(bytes([i]) * (4 * 1024 * 1024))
            smoke.verify(root, smoke.EXPECTED)

    def test_fixture(self):
        with tempfile.TemporaryDirectory(dir="target") as tmp:
            exe = Path(tmp) / "studiofs"
            exe.touch()
            first = smoke.prepare(exe)
            self.assertNotEqual(first, smoke.prepare(exe))
            self.assertEqual(first.parent, exe.parent.resolve())
            self.assertTrue((first / "client").is_dir())
            mirror = first / "mirror output"
            self.assertEqual(list(mirror.iterdir()), [])
            (mirror / ".studiofs-backup").write_bytes(bytes(16))
            (mirror / "empty").mkdir()
            payload = mirror / "side"
            payload.write_bytes(b"abc")
            expected = {"empty": None, "side": (3, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")}
            smoke.verify(mirror, expected)
            payload.write_bytes(b"abd")
            with self.assertRaises(ValueError):
                smoke.verify(mirror, expected)
            payload.write_bytes(b"abc")
            (mirror / "empty" / "foreign").touch()
            with self.assertRaises(ValueError):
                smoke.verify(mirror, expected)
            (mirror / "empty" / "foreign").unlink()
            payload.unlink()
            try:
                payload.symlink_to(exe.resolve())
            except PermissionError:
                # Standard Windows accounts may lack symlink creation rights.
                self.skipTest("symlink creation unavailable")
            with self.assertRaises(ValueError):
                smoke.verify(mirror, expected)


if __name__ == "__main__":
    unittest.main()
