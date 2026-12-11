import shutil
import tempfile
import unittest
from pathlib import Path

from tombstone_tier.clock import FakeClock
from tombstone_tier.engine import TombstoneEngine
from tombstone_tier.policy import TierPolicy
from tombstone_tier.scenario import run_scenario


class TestFullScenarioGates(unittest.TestCase):
    def test_scenario_report_passes_all_slo_gates(self) -> None:
        report = run_scenario(run_p99=False)
        self.assertTrue(report.passed, msg=repr([g.to_dict() for g in report.checks]))
        self.assertEqual(len(report.checks), 8)
        self.assertGreaterEqual(report.metrics["overall_recovery_ratio"], 0.85)
        self.assertLessEqual(report.metrics["disk_growth_ratio"], 0.20)
        self.assertEqual(report.metrics["resurrection_violations"], 0)
        self.assertEqual(report.metrics["reopen_violations"], 0)

    def test_scenario_with_p99_gate(self) -> None:
        report = run_scenario(run_p99=True)
        self.assertTrue(report.passed, msg=render_failure(report))
        query_gate = next(gate for gate in report.checks if gate.name == "query-p99-latency")
        self.assertTrue(query_gate.ok)
        self.assertLessEqual(report.metrics["query_p99_ms"], 120.0)
        self.assertEqual(report.metrics["query_samples"], 40_000)
        self.assertEqual(report.metrics["probe_count"], 40_000)


class TestTierWindows(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp(prefix="tomb-tier-window-")
        self.clock = FakeClock(0)
        self.policy = TierPolicy(cold_window_seconds=60.0, hot_window_seconds=600.0)

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def make_engine(self, **kwargs) -> TombstoneEngine:
        kwargs.setdefault("clock", self.clock)
        kwargs.setdefault("policy", self.policy)
        return TombstoneEngine(self.temp_dir, **kwargs)

    def test_cold_reclaimed_exactly_at_window_with_event_delay(self) -> None:
        engine = self.make_engine()
        for index in range(100):
            engine.put(f"cold-{index:03d}", b"c" * 64)
        for index in range(100):
            result = engine.delete(f"cold-{index:03d}")
            self.assertEqual(result.tier.value, "cold")

        self.clock.advance_seconds(30)
        half = engine.gc_cycle(self.clock.now_us())
        self.assertEqual(half.purged_keys, 0)

        self.clock.advance_seconds(29)
        before_boundary = engine.gc_cycle(self.clock.now_us())
        self.assertEqual(before_boundary.purged_keys, 0)
        self.assertEqual(engine.tombstone_count(), 100)

        self.clock.advance_seconds(1)
        exact = engine.gc_cycle(self.clock.now_us())
        self.assertEqual(exact.purged_keys, 100)
        self.assertEqual(engine.tombstone_count(), 0)
        self.assertEqual(engine.disk_bytes(), 0)
        engine.close()

    def test_hot_reclaimed_at_ten_minute_cap(self) -> None:
        engine = self.make_engine()
        for index in range(40):
            engine.put(f"hot-{index:03d}", b"h" * 64)
        snapshot = engine.snapshot()
        for index in range(40):
            result = engine.delete(f"hot-{index:03d}")
            self.assertEqual(result.tier.value, "hot")

        self.clock.advance_seconds(360)
        self.assertEqual(engine.gc_cycle(self.clock.now_us()).purged_keys, 0)
        self.clock.advance_seconds(239)
        self.assertEqual(engine.gc_cycle(self.clock.now_us()).purged_keys, 0)
        self.clock.advance_seconds(1)
        blocked_at_boundary = engine.gc_cycle(self.clock.now_us())
        self.assertEqual(blocked_at_boundary.purged_keys, 0)

        for index in range(40):
            self.assertEqual(snapshot.get(f"hot-{index:03d}"), b"h" * 64)
        snapshot.close()

        reclaimed = engine.gc_cycle(self.clock.now_us())
        self.assertEqual(reclaimed.purged_keys, 40)
        self.assertEqual(engine.disk_bytes(), 0)
        engine.close()

    def test_no_reclaim_before_cold_window(self) -> None:
        engine = self.make_engine()
        for index in range(20):
            engine.put(f"early-{index:02d}", b"e" * 32)
            engine.delete(f"early-{index:02d}")

        for advance_seconds in (1, 9, 49):
            self.clock.advance_seconds(advance_seconds)
            stats = engine.gc_cycle(self.clock.now_us())
            self.assertEqual(stats.purged_keys, 0)
            self.assertEqual(engine.tombstone_count(), 20)
        self.assertEqual(self.clock.now_us(), 59_000_000)

        engine.close()

    def test_segments_are_physically_removed_after_full_purge(self) -> None:
        engine = self.make_engine(segment_max_bytes=700)
        for index in range(120):
            engine.put(f"segment-{index:03d}", f"value-{index:03d}".encode() * 8)
        for index in range(120):
            engine.delete(f"segment-{index:03d}")

        self.assertGreater(len(engine.segment_ids()), 1)
        self.clock.advance_seconds(60)
        stats = engine.gc_cycle(self.clock.now_us())
        self.assertEqual(stats.purged_keys, 120)
        segment_files = list(Path(self.temp_dir, "segments").glob("seg-*.log"))
        self.assertEqual(segment_files, [])
        self.assertEqual(engine.disk_bytes(), 0)
        engine.close()

    def test_compacted_tombstone_reclaimed_in_later_cycle(self) -> None:
        clock = FakeClock(0)
        policy = TierPolicy(cold_window_seconds=1.0, hot_window_seconds=2.0)
        engine = TombstoneEngine(
            self.temp_dir,
            clock=clock,
            policy=policy,
            segment_max_bytes=64 * 1024 * 1024,
        )
        values = {index: b"v" * 100 for index in range(100)}
        for index, value in values.items():
            engine.put(f"compact-{index:03d}", value)

        for index in range(40):
            engine.delete(f"compact-{index:03d}")

        clock.advance_seconds(1)
        for index in range(40, 80):
            engine.delete(f"compact-{index:03d}")

        first_cycle = engine.gc_cycle(clock.now_us())
        self.assertGreaterEqual(first_cycle.compacted_segments, 1)
        self.assertEqual(first_cycle.purged_keys, 40)
        self.assertEqual(engine.tombstone_count(), 40)

        clock.advance_seconds(1)
        second_cycle = engine.gc_cycle(clock.now_us())
        self.assertEqual(second_cycle.purged_keys, 40)
        self.assertEqual(engine.tombstone_count(), 0)

        for index in range(80):
            self.assertIsNone(engine.get(f"compact-{index:03d}"))
        for index in range(80, 100):
            self.assertEqual(engine.get(f"compact-{index:03d}"), values[index])

        with engine._lock:
            for location in engine._index.values():
                self.assertIn(location.segment_id, engine._segments)
        engine.close()


def render_failure(report) -> str:
    return "\n".join(f"{gate.name}: {gate.ok} {gate.measured}" for gate in report.checks)


if __name__ == "__main__":
    unittest.main()
