import threading
import time
import unittest

from snapshot_registry import (
    CLEANUP_CONVERGENCE_SLA_SECONDS,
    MEMORY_BUDGET_BYTES,
    RegistryConfig,
    RegistryFull,
    SnapshotNotFound,
    SnapshotRegistry,
)


class FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make_registry(**overrides):
    config = RegistryConfig(**overrides)
    return SnapshotRegistry(config=config, autostart_cleaner=False)


class BudgetTests(unittest.TestCase):
    def test_default_memory_budget_is_256mb(self):
        self.assertEqual(RegistryConfig().memory_budget_bytes, MEMORY_BUDGET_BYTES)
        self.assertEqual(MEMORY_BUDGET_BYTES, 256 * 1024 * 1024)

    def test_count_budget_queues_then_times_out(self):
        registry = make_registry(max_snapshots=1, register_queue_timeout_seconds=0.2)
        registry.register("a", b"x")
        with self.assertRaises(RegistryFull):
            registry.register("b", b"y")

    def test_queued_register_admitted_after_slot_frees(self):
        clock = FakeClock()
        config = RegistryConfig(
            max_snapshots=1,
            retention_seconds=10.0,
            register_queue_timeout_seconds=5.0,
        )
        registry = SnapshotRegistry(config=config, clock=clock, autostart_cleaner=False)
        registry.register("a", b"x")
        clock.advance(20.0)  # expire "a"
        registry.cleanup_once()
        registry.register("b", b"y")  # admitted immediately after cleanup
        self.assertEqual(registry.metrics().registered_count, 1)

    def test_memory_budget_enforced(self):
        registry = make_registry(
            memory_budget_bytes=1024, register_queue_timeout_seconds=0.1
        )
        registry.register("a", b"x" * 1024)
        with self.assertRaises(RegistryFull):
            registry.register("b", b"y")
        with self.assertRaises(RegistryFull):
            registry.register("huge", b"z" * 2048)
        self.assertLessEqual(registry.metrics().used_bytes, 1024)

    def test_duplicate_id_rejected(self):
        registry = make_registry()
        registry.register("a", b"x")
        with self.assertRaises(ValueError):
            registry.register("a", b"y")


class CleanupConvergenceTests(unittest.TestCase):
    def test_expired_residue_converges_to_zero(self):
        clock = FakeClock()
        config = RegistryConfig(retention_seconds=60.0, cleanup_interval_seconds=1.0)
        registry = SnapshotRegistry(config=config, clock=clock, autostart_cleaner=False)
        for i in range(100):
            registry.register(f"snap-{i}", b"payload")
        clock.advance(61.0)
        removed = registry.cleanup_once()
        metrics = registry.metrics()
        self.assertEqual(removed, 100)
        self.assertEqual(metrics.expired_residue, 0)
        self.assertEqual(metrics.registered_count, 0)
        self.assertEqual(metrics.used_bytes, 0)

    def test_convergence_bound_under_five_minutes(self):
        registry = make_registry()
        self.assertLess(
            registry.convergence_bound_seconds(), CLEANUP_CONVERGENCE_SLA_SECONDS
        )

    def test_background_cleaner_removes_expired_entries(self):
        config = RegistryConfig(
            retention_seconds=0.1, cleanup_interval_seconds=0.02
        )
        registry = SnapshotRegistry(config=config)
        try:
            for i in range(20):
                registry.register(f"snap-{i}", b"p")
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if registry.metrics().expired_residue == 0 and registry.metrics().registered_count == 0:
                    break
                time.sleep(0.02)
            metrics = registry.metrics()
            self.assertEqual(metrics.expired_residue, 0)
            self.assertEqual(metrics.registered_count, 0)
        finally:
            registry.close()

    def test_pinned_read_survives_expiry_and_cleanup_defers(self):
        clock = FakeClock()
        config = RegistryConfig(
            retention_seconds=10.0, cleanup_interval_seconds=1.0, io_permits=1
        )
        registry = SnapshotRegistry(config=config, clock=clock, autostart_cleaner=False)
        registry.register("a", b"data")
        registry._permits.acquire()  # reader will pin, then block on the permit
        result = {}

        def reader():
            result["data"] = registry.read("a")

        thread = threading.Thread(target=reader)
        thread.start()
        deadline = time.monotonic() + 2.0
        while registry._entries["a"].pins == 0 and time.monotonic() < deadline:
            time.sleep(0.005)
        clock.advance(60.0)  # expire while the long read is in flight
        self.assertEqual(registry.cleanup_once(), 0)  # deferred, not removed
        registry._permits.release()
        thread.join(timeout=2.0)
        self.assertEqual(result["data"], b"data")
        self.assertEqual(registry.metrics().read_errors, 0)
        clock.advance(2.0)  # pass the deferred retry time
        self.assertEqual(registry.cleanup_once(), 1)  # removed after read finished
        self.assertEqual(registry.metrics().expired_residue, 0)


class ReadErrorSloTests(unittest.TestCase):
    def test_zero_read_errors_under_concurrent_reads_and_cleanup(self):
        config = RegistryConfig(
            max_snapshots=64,
            retention_seconds=0.15,
            cleanup_interval_seconds=0.01,
            io_permits=2,
        )
        registry = SnapshotRegistry(config=config)
        failures = []
        stop = threading.Event()

        # Long-lived snapshots that readers hammer while churn runs.
        for i in range(8):
            registry.register(f"stable-{i}", b"v" * 64, retention_seconds=3600.0)

        def reader():
            while not stop.is_set():
                for i in range(8):
                    try:
                        data = registry.read(f"stable-{i}")
                        if data != b"v" * 64:
                            failures.append("corrupt read")
                    except SnapshotNotFound:
                        failures.append("unexpected read error")
                    if len(failures) > 100:
                        return

        def churner():
            counter = 0
            while not stop.is_set():
                sid = f"churn-{counter % 32}"
                try:
                    registry.register(sid, b"c", timeout=0.05)
                except (RegistryFull, ValueError):
                    pass
                counter += 1

        threads = [threading.Thread(target=reader) for _ in range(4)]
        threads += [threading.Thread(target=churner) for _ in range(2)]
        try:
            for thread in threads:
                thread.start()
            time.sleep(1.0)
            stop.set()
            for thread in threads:
                thread.join(timeout=5.0)
            metrics = registry.metrics()
            self.assertEqual(failures, [])
            self.assertEqual(metrics.read_errors, 0)
        finally:
            stop.set()
            registry.close()

    def test_read_of_unknown_or_expired_snapshot_raises(self):
        clock = FakeClock()
        config = RegistryConfig(retention_seconds=5.0)
        registry = SnapshotRegistry(config=config, clock=clock, autostart_cleaner=False)
        registry.register("a", b"x")
        with self.assertRaises(SnapshotNotFound):
            registry.read("missing")
        clock.advance(10.0)
        with self.assertRaises(SnapshotNotFound):
            registry.read("a")


if __name__ == "__main__":
    unittest.main()
