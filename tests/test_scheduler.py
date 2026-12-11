import shutil
import tempfile
import time
import unittest

from tombstone_tier.engine import TombstoneEngine
from tombstone_tier.policy import TierPolicy
from tombstone_tier.scheduler import BackgroundScheduler


class TestBackgroundScheduler(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp(prefix="tomb-scheduler-test-")

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_async_cold_reclaim_within_window_and_tick(self) -> None:
        policy = TierPolicy(cold_window_seconds=0.20, hot_window_seconds=0.40)
        engine = TombstoneEngine(self.temp_dir, policy=policy)
        try:
            for index in range(120):
                engine.put(f"async-cold-{index:03d}", b"z" * 96)
            for index in range(120):
                engine.delete(f"async-cold-{index:03d}")

            scheduler = BackgroundScheduler(engine, interval_seconds=0.01)
            scheduler.start()
            started = time.monotonic()
            try:
                deadline = started + 5.0
                while engine.tombstone_count() > 0 and time.monotonic() < deadline:
                    time.sleep(0.01)
                elapsed = time.monotonic() - started
                self.assertEqual(engine.tombstone_count(), 0)
                self.assertLess(elapsed, 2.0)
                self.assertGreaterEqual(scheduler.cycles, 1)
            finally:
                scheduler.stop(timeout=2.0)
                self.assertFalse(scheduler.running)
        finally:
            engine.close()

    def test_scheduler_stop_is_clean(self) -> None:
        engine = TombstoneEngine(
            self.temp_dir,
            policy=TierPolicy(cold_window_seconds=1.0, hot_window_seconds=2.0),
        )
        scheduler = BackgroundScheduler(engine, interval_seconds=0.01)
        scheduler.start()
        time.sleep(0.05)
        self.assertTrue(scheduler.running)
        scheduler.stop(timeout=2.0)
        self.assertFalse(scheduler.running)
        scheduler.stop(timeout=2.0)
        engine.close()


if __name__ == "__main__":
    unittest.main()
