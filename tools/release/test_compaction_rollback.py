"""Unit tests for compaction rollback compaction log parsing, runtime-stats thresholds, and streaming hashes."""

from __future__ import annotations

import hashlib
import os
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import compaction_rollback as driver  # noqa: E402


class RuntimeStatsParsingTests(unittest.TestCase):
    def test_parses_gauges_and_counters_and_ignores_comments(self) -> None:
        sample = """
# studiofs_runtime_stats schema_version=1
gauge system.schema_version count 1
gauge metadata.metadata_redb_physical_file_bytes bytes 6291456
gauge metadata.metadata_redb_fragmented_bytes bytes 2097152
counter metadata.metadata_redb_compaction_compacted_total count 2
histogram_bucket bridge.read_latency_ns 1000 5
"""
        stats = driver.parse_runtime_stats(sample)
        self.assertEqual(stats["system.schema_version"], 1)
        self.assertEqual(stats["metadata.metadata_redb_physical_file_bytes"], 6291456)
        self.assertEqual(stats["metadata.metadata_redb_fragmented_bytes"], 2097152)
        self.assertEqual(stats["metadata.metadata_redb_compaction_compacted_total"], 2)
        self.assertNotIn("bridge.read_latency_ns", stats)

    def test_compaction_worthwhile_enforces_size_absolute_and_ratio_thresholds(self) -> None:
        # Exact boundary: 4 MiB file, 1 MiB fragmented (25%).
        self.assertTrue(
            driver.compaction_worthwhile({
                "metadata.metadata_redb_physical_file_bytes": 4 * 1024 * 1024,
                "metadata.metadata_redb_fragmented_bytes": 1024 * 1024,
            })
        )
        # Below 4 MiB file size.
        self.assertFalse(
            driver.compaction_worthwhile({
                "metadata.metadata_redb_physical_file_bytes": 4 * 1024 * 1024 - 4096,
                "metadata.metadata_redb_fragmented_bytes": 2 * 1024 * 1024,
            })
        )
        # Below 1 MiB fragmented bytes.
        self.assertFalse(
            driver.compaction_worthwhile({
                "metadata.metadata_redb_physical_file_bytes": 4 * 1024 * 1024,
                "metadata.metadata_redb_fragmented_bytes": 1024 * 1024 - 1,
            })
        )
        # Below 25% ratio (8 MiB file, 1.5 MiB fragmented = 18.75%).
        self.assertFalse(
            driver.compaction_worthwhile({
                "metadata.metadata_redb_physical_file_bytes": 8 * 1024 * 1024,
                "metadata.metadata_redb_fragmented_bytes": int(1.5 * 1024 * 1024),
            })
        )
        # Missing page stats must return False.
        self.assertFalse(
            driver.compaction_worthwhile({
                "metadata.metadata_redb_physical_file_bytes": 8 * 1024 * 1024,
            })
        )


class CompactionLogParsingTests(unittest.TestCase):
    def test_parses_ansi_colored_compacted_attempt(self) -> None:
        log = (
            "\x1b[2m2026-12-01T15:30:00.123456Z\x1b[0m \x1b[32m INFO\x1b[0m "
            "startup compacted local metadata storage \x1b[3melapsed_ms\x1b[0m\x1b[2m=\x1b[0m41\n"
            "\x1b[2m2026-12-01T15:46:00.654321Z\x1b[0m \x1b[32m INFO\x1b[0m "
            "local metadata redb compaction attempt "
            "\x1b[3mtrigger_reason\x1b[0m\x1b[2m=\x1b[0m\"redb_size_and_fragmentation_threshold\" "
            "\x1b[3midle_ms\x1b[0m\x1b[2m=\x1b[0m900412 "
            "\x1b[3mresult\x1b[0m\x1b[2m=\x1b[0m\"compacted\" "
            "\x1b[3melapsed_ms\x1b[0m\x1b[2m=\x1b[0m87 "
            "\x1b[3mbytes_before\x1b[0m\x1b[2m=\x1b[0mSome(8388608) "
            "\x1b[3mbytes_after\x1b[0m\x1b[2m=\x1b[0mSome(1572864) "
            "\x1b[3mforeground_metadata_work_arrived\x1b[0m\x1b[2m=\x1b[0mfalse\n"
        )
        startups = driver.parse_startup_compactions(log)
        self.assertEqual(len(startups), 1)
        self.assertEqual(startups[0]["elapsed_ms"], 41)

        attempts = driver.parse_compaction_attempts(log)
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0]["result"], "compacted")
        self.assertEqual(attempts[0]["trigger_reason"], "redb_size_and_fragmentation_threshold")
        self.assertEqual(attempts[0]["idle_ms"], 900412)
        self.assertEqual(attempts[0]["elapsed_ms"], 87)
        self.assertEqual(attempts[0]["bytes_before"], 8388608)
        self.assertEqual(attempts[0]["bytes_after"], 1572864)
        self.assertFalse(attempts[0]["foreground_metadata_work_arrived"])

    def test_parses_unquoted_skipped_busy_attempt(self) -> None:
        log = (
            "2026-12-01T15:46:00Z DEBUG local metadata redb compaction attempt "
            "trigger_reason=redb_size_and_fragmentation_threshold idle_ms=900001 "
            "result=skipped_busy elapsed_ms=1 bytes_before=Some(6291456) bytes_after=Some(6291456) "
            "foreground_metadata_work_arrived=true\n"
        )
        attempts = driver.parse_compaction_attempts(log)
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0]["result"], "skipped_busy")
        self.assertTrue(attempts[0]["foreground_metadata_work_arrived"])


class StreamingHashTests(unittest.TestCase):
    def test_write_random_file_matches_sha_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "nested" / "payload.bin"
            size, digest = driver.write_random_file(p, 150_000, chunk_size=32_768)
            self.assertEqual(size, 150_000)
            self.assertEqual(driver.sha_file(p, chunk_size=16_384), (size, digest))
            self.assertEqual(hashlib.sha256(p.read_bytes()).hexdigest(), digest)


class _FakeRun:
    def __init__(self) -> None:
        self.results: list[tuple[str, bool, str]] = []

    def check(self, name: str, ok: bool, detail: str = "", fatal: bool = True) -> None:
        self.results.append((name, bool(ok), detail))


class _FakeClient:
    def __init__(self, root: Path) -> None:
        self.run = _FakeRun()
        self.label = "client"
        self.root = root

    def path(self, rel: str) -> Path:
        return self.root / rel


class VerifyExpectedTests(unittest.TestCase):
    def test_reads_every_churn_survivor_and_checks_every_deleted_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            c = _FakeClient(Path(tmp))
            exp = (len(driver.CHURN_SURVIVOR_DATA), hashlib.sha256(driver.CHURN_SURVIVOR_DATA).hexdigest())
            expected: dict[str, tuple[int, str]] = {}
            for i in range(5):
                rel = f"churn/b01/keep-{i}.dat"
                c.path(rel).parent.mkdir(parents=True, exist_ok=True)
                c.path(rel).write_bytes(driver.CHURN_SURVIVOR_DATA)
                expected[rel] = exp
            c.path("churn/b01/keep-3.dat").write_bytes(b"torn")
            c.path("churn/b01/gone-1.dat").write_bytes(b"")
            absent = ["churn/b01/gone-0.dat", "churn/b01/gone-1.dat"]

            driver.verify_expected(c, "old", expected, absent)  # type: ignore[arg-type]

            by_name = {name: (ok, detail) for name, ok, detail in c.run.results}
            ok, detail = by_name["client old read all 5 churn survivors"]
            self.assertFalse(ok)
            self.assertIn("keep-3.dat", detail)
            ok, detail = by_name["client old all 2 deleted churn files absent"]
            self.assertFalse(ok)
            self.assertIn("gone-1.dat", detail)


class DrainedTests(unittest.TestCase):
    def test_requires_every_counter_zero_from_both_binaries(self) -> None:
        zero = {k: 0 for k in driver.DRAIN_KEYS}
        self.assertTrue(driver.drained(zero))
        self.assertFalse(driver.drained({**zero, "pending_uploads.old": 1}))
        self.assertFalse(driver.drained({**zero, "unpublished.new": None}))


class LoadEnvTests(unittest.TestCase):
    KEYS = (
        "STUDIOFS_S3_ACCESS_KEY",
        "STUDIOFS_S3_SECRET_KEY",
        "STUDIOFS_TEST_PG_DSN",
        "STUDIOFS_S3_ENDPOINT",
        "STUDIOFS_S3_BUCKET",
    )

    def test_missing_dotenv_uses_environment_only(self) -> None:
        values = {k: f"value-for-{k.lower()}" for k in self.KEYS}
        with tempfile.TemporaryDirectory() as tmp, unittest.mock.patch.dict(os.environ, values):
            env = driver.base.load_env(Path(tmp) / ".env")
        self.assertEqual({k: env[k] for k in self.KEYS}, values)

    def test_missing_key_names_it_without_values(self) -> None:
        values = {k: f"value-for-{k.lower()}" for k in self.KEYS if k != "STUDIOFS_TEST_PG_DSN"}
        cleared = {k: "" for k in self.KEYS}
        with tempfile.TemporaryDirectory() as tmp, unittest.mock.patch.dict(os.environ, {**cleared, **values}):
            with self.assertRaises(SystemExit) as raised:
                driver.base.load_env(Path(tmp) / ".env")
        message = str(raised.exception)
        self.assertIn("STUDIOFS_TEST_PG_DSN", message)
        self.assertNotIn("value-for-", message)


if __name__ == "__main__":
    unittest.main()
