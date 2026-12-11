from __future__ import annotations

import threading
import unittest

from handoff.benchmark import BenchmarkConfig, ExecutionJournal, run_benchmark
from handoff.model import ClaimToken, HandoffMode, Priority
from handoff.scheduler import HandoffScheduler, StaleClaimError, WorkerPool
from handoff.simulation import LowPriorityDeadlineSimulation


class SchedulerContractTests(unittest.TestCase):
    def test_claim_is_cas_and_completion_requires_fencing_token(self) -> None:
        scheduler = HandoffScheduler()
        scheduler.add_domain("a")
        scheduler.submit("task-1", priority=Priority.HIGH, domain="a")

        claim = scheduler.claim("a", "worker-0", timeout=0.0)
        self.assertIsNotNone(claim)
        assert claim is not None
        self.assertEqual(claim.task_id, "task-1")
        self.assertEqual(claim.fence, 1)

        self.assertIsNone(scheduler.claim("a", "worker-1", timeout=0.0))
        task = scheduler.complete(claim, result="done")
        self.assertEqual(task.state.value, "completed")

        with self.assertRaises(StaleClaimError):
            scheduler.complete(claim)

        forged = ClaimToken(
            task_id="task-1",
            domain="a",
            worker_id="worker-1",
            fence=99,
            token="forged",
            claimed_at=claim.claimed_at,
        )
        with self.assertRaises(StaleClaimError):
            scheduler.complete(forged)

    def test_priority_aging_promotes_low_at_ten_seconds(self) -> None:
        current_time = 0.0
        scheduler = HandoffScheduler(
            clock=lambda: current_time, low_aging_seconds=10.0
        )
        scheduler.add_domain("a")
        scheduler.submit(
            "high-1", priority=Priority.HIGH, domain="a", enqueued_at=0.0
        )
        scheduler.submit(
            "high-2", priority=Priority.HIGH, domain="a", enqueued_at=0.0
        )
        scheduler.submit(
            "low", priority=Priority.LOW, domain="a", enqueued_at=0.0
        )

        high_claim = scheduler.claim("a", "w", timeout=0.0)
        self.assertIsNotNone(high_claim)
        assert high_claim is not None
        self.assertEqual(high_claim.task_id, "high-1")
        scheduler.complete(high_claim)

        current_time = 9.999
        before_deadline = scheduler.claim("a", "w", timeout=0.0)
        self.assertIsNotNone(before_deadline)
        assert before_deadline is not None
        self.assertEqual(before_deadline.task_id, "high-2")
        scheduler.complete(before_deadline)

        current_time = 10.0
        low_claim = scheduler.claim("a", "w", timeout=0.0)
        self.assertIsNotNone(low_claim)
        assert low_claim is not None
        self.assertEqual(low_claim.task_id, "low")

    def test_handoff_moves_only_queued_tasks_and_preserves_active_claim(self) -> None:
        scheduler = HandoffScheduler()
        journal = ExecutionJournal()
        scheduler.add_domain("old-a")
        scheduler.add_domain("new-b")

        active_started = threading.Event()
        release_active = threading.Event()

        def handler(task):
            if task.task_id == "active":
                active_started.set()
                self.assertTrue(release_active.wait(timeout=2.0))
            journal.record(task)
            return "ok"

        source_pool = WorkerPool(scheduler, "old-a", 1, handler)
        target_pool = WorkerPool(scheduler, "new-b", 1, handler)
        source_pool.start()
        target_pool.start()

        try:
            scheduler.submit("active", priority=Priority.HIGH, domain="old-a")
            self.assertTrue(active_started.wait(timeout=2.0))

            for index in range(20):
                scheduler.submit(f"queued-{index}", domain="old-a")

            report = scheduler.handoff(
                "old-a", "new-b", HandoffMode.DRAIN, handoff_id="handoff-test"
            )
            self.assertEqual(report.transferred, 20)
            self.assertEqual(scheduler.queue_size("old-a"), 0)
            self.assertEqual(scheduler.queue_size("new-b"), 20)
            self.assertEqual(scheduler.active_count("old-a"), 1)
            self.assertEqual(scheduler.active_count("new-b"), 0)

            release_active.set()
            self.assertTrue(scheduler.wait_until_complete(timeout=3.0))
            self.assertEqual(journal.total_executions, 21)
            self.assertEqual(journal.duplicate_ids(), {})
            self.assertEqual(source_pool.errors, [])
            self.assertEqual(target_pool.errors, [])
        finally:
            release_active.set()
            self.assertTrue(source_pool.stop(timeout=2.0))
            self.assertTrue(target_pool.stop(timeout=2.0))

    def test_handoff_idempotent_for_retry_same_id(self) -> None:
        scheduler = HandoffScheduler()
        scheduler.add_domain("a")
        scheduler.add_domain("b")
        for index in range(5):
            scheduler.submit(f"task-{index}", domain="a")

        first = scheduler.handoff("a", "b", handoff_id="same-handoff")
        second = scheduler.handoff("a", "b", handoff_id="same-handoff")
        self.assertIs(first, second)
        self.assertEqual(first.transferred, 5)
        self.assertEqual(len(scheduler.handoff_reports()), 1)

    def test_deterministic_low_priority_deadline(self) -> None:
        report = LowPriorityDeadlineSimulation().run()
        self.assertTrue(report["within_deadline"])
        self.assertEqual(report["max_low_priority_wait_s"], 10.0)
        self.assertEqual(report["low_task"]["claimed_at_s"], 10.0)
        self.assertTrue(report["low_task"]["promoted"])

    def test_small_concurrent_scenario_preserves_invariants(self) -> None:
        config = BenchmarkConfig(
            tasks=480,
            workers_per_domain=3,
            initial_backlog=160,
            stream_tasks=160,
            contraction_backlog=160,
            churn_iterations=5,
            handoff_interval_seconds=0.001,
            seed=40018,
        )
        report = run_benchmark(config)
        self.assertTrue(report["passed"], msg=report["checks"])
        self.assertEqual(report["execution"]["submitted"], 480)
        self.assertEqual(report["execution"]["unique_executed"], 480)
        self.assertEqual(report["execution"]["total_executions"], 480)
        self.assertEqual(report["execution"]["duplicate_task_ids"], {})
        self.assertLessEqual(
            report["latency_ms"]["dispatch_enqueue_to_claim"]["p99_ms"], 150.0
        )


if __name__ == "__main__":
    unittest.main()
