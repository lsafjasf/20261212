import unittest

from adaptive_index.latency import RollingLatency


class RollingLatencyTests(unittest.TestCase):
    def test_reports_p99_bucket(self) -> None:
        latency = RollingLatency(window_s=60, bucket_ms=1)
        for value in range(1, 101):
            latency.observe(float(value), 0.0)

        self.assertGreaterEqual(latency.p99(0.0), 99.0)
        self.assertLessEqual(latency.p99(0.0), 100.0)

    def test_expires_old_samples(self) -> None:
        latency = RollingLatency(window_s=5, bucket_ms=1)
        latency.observe(500.0, 0.0)
        latency.observe(10.0, 5.1)

        self.assertLessEqual(latency.p99(5.1), 11.0)
