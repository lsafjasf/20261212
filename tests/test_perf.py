import tempfile
import shutil
import unittest
import time

from tombstone_tier.engine import TombstoneEngine
from tombstone_tier.metrics import latency_summary


class TestQueryP99(unittest.TestCase):
    def test_query_p99_under_120ms(self) -> None:
        temp_dir = tempfile.mkdtemp(prefix="tomb-perf-test-")
        engine = TombstoneEngine(temp_dir, segment_max_bytes=64 * 1024 * 1024)
        key_count = 2_000
        try:
            for index in range(key_count):
                engine.put(f"perf-{index:06d}", b"p" * 256)

            for index in range(1_000):
                self.assertIsNotNone(engine.get(f"perf-{index % key_count:06d}"))

            samples_ns: list[int] = []
            for sample_index in range(40_000):
                key = f"perf-{sample_index % key_count:06d}"
                started = time.perf_counter_ns()
                value = engine.get(key)
                elapsed_ns = time.perf_counter_ns() - started
                self.assertIsNotNone(value)
                samples_ns.append(elapsed_ns)

            summary = latency_summary(samples_ns)
            print(
                f"\nquery latency: p50={summary['p50_ms']:.4f}ms "
                f"p99={summary['p99_ms']:.4f}ms max={summary['max_ms']:.3f}ms "
                f"(40000 reads, budget 120.0ms)"
            )
            self.assertLessEqual(summary["p99_ms"], 120.0)
        finally:
            engine.close()
            shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
