import threading
import unittest

from memory_negotiation import (
    InvalidMemoryRequest,
    MemoryCoordinator,
    Priority,
    QuotaRejected,
    VirtualClock,
)
from memory_negotiation.models import GiB, MiB


class CoordinatorAccountingTests(unittest.TestCase):
    def test_registration_respects_global_hard_capacity(self) -> None:
        coordinator = MemoryCoordinator(100 * MiB)
        coordinator.register_task("a", 60 * MiB)
        coordinator.register_task("b", 40 * MiB)

        with self.assertRaises(QuotaRejected):
            coordinator.register_task("c", 1)
        with self.assertRaises(InvalidMemoryRequest):
            coordinator.register_task("a", 1 * MiB)
        with self.assertRaises(InvalidMemoryRequest):
            coordinator.register_task("bad", 101 * MiB)

        report = coordinator.verify_invariants()
        self.assertEqual(report.total_limit_bytes, 100 * MiB)
        self.assertEqual(report.free_quota_bytes, 0)

    def test_allocate_release_and_duplicate_release(self) -> None:
        coordinator = MemoryCoordinator(10 * MiB)
        coordinator.register_task("worker", 4 * MiB, max_limit_bytes=10 * MiB)

        result = coordinator.allocate("worker", 1 * MiB, request_id="lease-1")
        self.assertEqual(result.status, "granted")
        self.assertEqual(result.allocation_id, "lease-1")

        report = coordinator.verify_invariants()
        self.assertEqual(report.total_active_bytes, 1 * MiB)
        self.assertTrue(coordinator.release_allocation("lease-1"))
        self.assertFalse(coordinator.release_allocation("lease-1"))
        self.assertEqual(coordinator.verify_invariants().total_active_bytes, 0)

    def test_idle_headroom_transfer_is_atomic(self) -> None:
        coordinator = MemoryCoordinator(100 * MiB)
        coordinator.register_task(
            "high", 40 * MiB, priority=Priority.HIGH, max_limit_bytes=100 * MiB
        )
        coordinator.register_task("low", 60 * MiB, priority=Priority.LOW)
        coordinator.allocate("low", 10 * MiB, request_id="low-usage")

        result = coordinator.allocate("high", 80 * MiB, request_id="high-burst")
        negotiation = result.negotiation
        self.assertIsNotNone(negotiation)
        self.assertEqual(negotiation.status.value, "committed")
        self.assertEqual(negotiation.transfer_bytes, 40 * MiB)
        self.assertEqual(negotiation.checkpoint_bytes, 0)
        self.assertEqual(result.limit_bytes, 80 * MiB)

        tasks = {task.id: task for task in coordinator.list_tasks()}
        self.assertEqual(tasks["high"].limit_bytes, 80 * MiB)
        self.assertEqual(tasks["low"].limit_bytes, 20 * MiB)
        self.assertEqual(tasks["low"].state.value, "active")
        coordinator.verify_invariants()

    def test_preemption_pause_budget_and_checkpoint_restore(self) -> None:
        clock = VirtualClock(1000.0)
        coordinator = MemoryCoordinator(100 * MiB, clock=clock.now)
        coordinator.register_task(
            "burst", 40 * MiB, priority=Priority.HIGH, max_limit_bytes=100 * MiB
        )
        coordinator.register_task(
            "low-task", 60 * MiB, priority=Priority.LOW, max_limit_bytes=100 * MiB
        )
        for index in range(6):
            coordinator.allocate(
                "low-task", 10 * MiB, request_id=f"low-lease-{index}"
            )

        result = coordinator.allocate("burst", 80 * MiB, request_id="burst-lease")
        negotiation = result.negotiation
        self.assertIsNotNone(negotiation)
        self.assertEqual(negotiation.preempted_tasks, ("low-task",))
        self.assertEqual(negotiation.checkpoint_bytes, 40 * MiB)

        low_task = coordinator.get_task("low-task")
        self.assertEqual(low_task.state.value, "paused")
        self.assertEqual(low_task.pause_count, 1)
        self.assertEqual(low_task.pause_deadline, 1030.0)
        self.assertTrue(low_task.confirmed)
        with self.assertRaises(InvalidMemoryRequest):
            coordinator.release_allocation("low-lease-0")

        self.assertEqual(coordinator.reap_pauses(1029.999), ())
        self.assertTrue(coordinator.audit(1029.999).passed)
        self.assertEqual(coordinator.reap_pauses(1030.0), ("low-task",))
        audit = coordinator.verify_invariants(1030.0)
        self.assertLessEqual(audit.max_pause_seconds, 30.0)
        self.assertEqual(audit.max_pause_seconds, 30.0)

        checkpoint_id = coordinator.get_task("low-task").checkpoint_ids[0]
        coordinator.release_allocation("burst-lease")
        restored = coordinator.restore_checkpoint(checkpoint_id, now=1031.0)
        self.assertEqual(restored.restored_bytes, 40 * MiB)
        self.assertEqual(len(restored.allocation_ids), 4)
        coordinator.verify_invariants(1031.0)

        remaining = coordinator.get_task("low-task")
        self.assertEqual(remaining.id, "low-task")
        self.assertEqual(remaining.state.value, "active")

    def test_same_priority_waits_in_queue_until_release(self) -> None:
        coordinator = MemoryCoordinator(100 * MiB)
        coordinator.register_task("a", 50 * MiB, priority=Priority.NORMAL)
        coordinator.register_task("b", 49 * MiB, priority=Priority.NORMAL)
        coordinator.register_task("c", 1 * MiB, priority=Priority.NORMAL, max_limit_bytes=100 * MiB)
        coordinator.allocate("a", 50 * MiB, request_id="a-full")
        coordinator.allocate("b", 49 * MiB, request_id="b-full")

        queued = coordinator.request_limit(
            "c", 50 * MiB, request_id="c-request", enqueue=True
        )
        self.assertEqual(queued.status.value, "queued")

        first_reconcile = coordinator.reconcile()
        self.assertEqual(first_reconcile[0].status.value, "rejected")
        self.assertEqual(coordinator.snapshot()["queued_count"], 1)

        coordinator.release_allocation("a-full")
        second_reconcile = coordinator.reconcile()
        self.assertEqual(second_reconcile[0].status.value, "committed")
        self.assertEqual(coordinator.snapshot()["queued_count"], 0)

        granted = coordinator.allocate("c", 50 * MiB, request_id="c-lease")
        self.assertEqual(granted.status, "granted")
        coordinator.verify_invariants()

    def test_impossible_oversized_request_is_terminal(self) -> None:
        coordinator = MemoryCoordinator(10 * MiB)
        coordinator.register_task("worker", 4 * MiB, max_limit_bytes=10 * MiB)
        before = coordinator.snapshot()

        with self.assertRaises(QuotaRejected) as context:
            coordinator.allocate("worker", 11 * MiB, request_id="too-large")
        self.assertFalse(context.exception.retryable)
        self.assertEqual(context.exception.reason, "beyond_task_max")

        after = coordinator.snapshot()
        self.assertEqual(after["total_limit_bytes"], before["total_limit_bytes"])
        self.assertEqual(after["allocation_count"], 0)

        with self.assertRaises(InvalidMemoryRequest):
            coordinator.request_limit("worker", 11 * MiB)

    def test_concurrent_leases_preserve_invariants(self) -> None:
        coordinator = MemoryCoordinator(12 * 1024 * MiB)
        workers = 12
        for index in range(workers):
            coordinator.register_task(
                f"worker-{index}", 1 * GiB, max_limit_bytes=2 * GiB
            )

        errors: list[BaseException] = []
        barrier = threading.Barrier(workers)

        def run(index: int) -> None:
            try:
                barrier.wait()
                task_id = f"worker-{index}"
                for iteration in range(100):
                    size = ((iteration % 16) + 1) * MiB
                    result = coordinator.allocate(
                        task_id, size, request_id=f"t{index}-{iteration}"
                    )
                    coordinator.release_allocation(result.allocation_id)
            except BaseException as exc:  # pragma: no cover - reported by test
                errors.append(exc)

        threads = [threading.Thread(target=run, args=(index,)) for index in range(workers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        report = coordinator.verify_invariants()
        self.assertEqual(report.violations, ())


if __name__ == "__main__":
    unittest.main()
