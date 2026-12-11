import os
import shutil
import tempfile
import threading
import time
import unittest

from lsm import LSMStore

RECOVERY_BUDGET_S = 15.0
SPACE_OVERHEAD_BUDGET = 0.15
P99_BUDGET_MS = 100.0


class PerfBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="lsm-perf-")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)


class TestRecoveryTime(PerfBase):
    def test_recovery_under_15s(self):
        store = LSMStore(self.dir, memtable_limit=50)
        for i in range(20000):
            store.put(f"key{i:08d}", f"value-{i}")
        store.flush()
        for _ in range(10):
            store.compact()
        store.close()

        start = time.monotonic()
        reopened = LSMStore(self.dir)
        elapsed = time.monotonic() - start
        print(f"\nrecovery: {elapsed:.3f}s (budget {RECOVERY_BUDGET_S}s)")
        self.assertLess(elapsed, RECOVERY_BUDGET_S)
        self.assertEqual(reopened.get("key00000000"), "value-0")
        reopened.close()


class TestSpaceOverhead(PerfBase):
    def test_temp_space_under_15_percent(self):
        store = LSMStore(self.dir, memtable_limit=20)
        for i in range(2000):
            store.put(f"key{i:08d}", "x" * 64)
        store.flush()
        live = store.live_bytes()
        self.assertGreater(live, 0)

        peak = [0.0]
        stop = threading.Event()

        def sampler():
            while not stop.is_set():
                overhead = store.temp_bytes()
                peak[0] = max(peak[0], overhead / store.live_bytes())
                time.sleep(0.0005)

        t = threading.Thread(target=sampler)
        t.start()
        while store.compact():
            pass
        stop.set()
        t.join()
        store.close()
        print(f"\npeak temp space: {peak[0]*100:.2f}% "
              f"(budget {SPACE_OVERHEAD_BUDGET*100:.0f}%)")
        self.assertLessEqual(peak[0], SPACE_OVERHEAD_BUDGET)


class TestQueryLatency(PerfBase):
    def test_p99_under_100ms(self):
        store = LSMStore(self.dir, memtable_limit=100)
        for i in range(5000):
            store.put(f"key{i:08d}", f"value-{i}")
        store.flush()
        for _ in range(5):
            store.compact()

        samples = []
        for i in range(20000):
            key = f"key{(i * 7919) % 5000:08d}"
            start = time.perf_counter_ns()
            store.get(key)
            samples.append((time.perf_counter_ns() - start) / 1e6)
        store.close()
        samples.sort()
        p99 = samples[int(len(samples) * 0.99)]
        print(f"\nquery p99: {p99:.3f}ms (budget {P99_BUDGET_MS}ms)")
        self.assertLess(p99, P99_BUDGET_MS)


if __name__ == "__main__":
    unittest.main()
