import threading
import unittest

from workflow_migration import (
    EffectRegistry,
    Generation,
    MigrationConfig,
    Migrator,
    Route,
    RouteRegistry,
    Router,
    StepWorker,
    StaleGenerationError,
)
from workflow_migration.store import CoordinatorStore


def build_stack():
    old = CoordinatorStore("old", Generation.OLD)
    new = CoordinatorStore("new", Generation.NEW)
    registry = RouteRegistry()
    router = Router(old, new, registry)
    effects = EffectRegistry()
    migrator = Migrator(old, new, router, MigrationConfig(
        lease_drain_timeout_s=2.0
    ))
    return old, new, router, effects, migrator


def start_run(store, router, run_id, now=0):
    record = store.create_run(run_id, now)
    router.admit_run(run_id, record)
    return record


class MigrationTests(unittest.TestCase):
    TOTAL_STEPS = 4

    def _drive(self, worker, run_id):
        for i in range(self.TOTAL_STEPS):
            outcome = worker.execute_next_step(
                run_id, self.TOTAL_STEPS, now_ms=100 + i
            )
            if i < self.TOTAL_STEPS - 1:
                self.assertTrue(outcome.side_effect_executed)
        final = worker.execute_next_step(
            run_id, self.TOTAL_STEPS, now_ms=100 + self.TOTAL_STEPS
        )
        self.assertIsNone(final.step_index)

    def test_steps_and_side_effects_are_exactly_once(self):
        old, new, router, effects, migrator = build_stack()
        start_run(old, router, "r1")
        worker = StepWorker("w1", router, effects)
        self._drive(worker, "r1")
        for i in range(self.TOTAL_STEPS):
            self.assertEqual(effects.execution_count("r1", i), 1)
        record = old.read_run("r1")
        self.assertEqual(sorted(record.steps), list(range(self.TOTAL_STEPS)))
        self.assertTrue(record.done)

    def test_cutover_moves_state_without_loss_or_duplication(self):
        old, new, router, effects, migrator = build_stack()
        start_run(old, router, "r1")
        start_run(old, router, "r2")
        worker = StepWorker("w1", router, effects)
        worker.execute_next_step("r1", self.TOTAL_STEPS, now_ms=1)
        for i in range(2):
            worker.execute_next_step("r2", self.TOTAL_STEPS, now_ms=i)

        migrator.backfill_baseline()
        migrator.apply_cdc(drain=True)
        stats = migrator.cutover()

        self.assertEqual(stats.runs_cut_over, 2)
        self.assertEqual(stats.verification_failures, 0)
        self.assertTrue(router.route("r1").generation == Generation.NEW)
        self.assertTrue(router.route("r2").generation == Generation.NEW)
        for run_id, expected_steps in (("r1", 1), ("r2", 2)):
            copied = new.read_run(run_id)
            self.assertEqual(len(copied.steps), expected_steps)
            self.assertEqual(
                copied.checksum(), old.read_run(run_id).checksum()
            )

        # Remaining steps run on the new generation, still exactly once.
        for i in range(self.TOTAL_STEPS - 1):
            worker.execute_next_step("r1", self.TOTAL_STEPS, now_ms=200 + i)
        for i in range(self.TOTAL_STEPS - 2):
            worker.execute_next_step("r2", self.TOTAL_STEPS, now_ms=200 + i)
        for i in range(self.TOTAL_STEPS):
            self.assertEqual(effects.execution_count("r1", i), 1)
            self.assertEqual(effects.execution_count("r2", i), 1)

    def test_inflight_run_resumes_at_completed_step_boundary(self):
        old, new, router, effects, migrator = build_stack()
        start_run(old, router, "r1")
        worker = StepWorker("w1", router, effects)
        worker.execute_next_step("r1", self.TOTAL_STEPS, now_ms=1)

        migrator.backfill_baseline()
        route = router.route("r1")
        lease = old.acquire_lease("r1", "w2", route)
        with self.assertRaisesRegex(Exception, "did not drain"):
            migrator._cut_over_run("r1", router.current_epoch() + 1)
        old.release_lease("r1", "w2")

        migrator.cutover()
        copied = new.read_run("r1")
        self.assertEqual(set(copied.steps), {0})
        outcome = worker.execute_next_step("r1", self.TOTAL_STEPS, now_ms=9)
        self.assertEqual(outcome.step_index, 1)
        self.assertTrue(outcome.side_effect_executed)

    def test_fenced_old_read_raises_and_worker_retries_on_new(self):
        old, new, router, effects, migrator = build_stack()
        start_run(old, router, "r1")
        worker = StepWorker("w1", router, effects)
        worker.execute_next_step("r1", self.TOTAL_STEPS, now_ms=1)
        migrator.backfill_baseline()
        migrator.cutover()

        stale_route = Route(
            epoch=router.current_epoch() - 1,
            generation=Generation.OLD,
            run_version=1,
            checksum="",
        )
        with self.assertRaises(StaleGenerationError):
            old.get_run("r1", stale_route)

        outcome = worker.execute_next_step("r1", self.TOTAL_STEPS, now_ms=2)
        self.assertEqual(outcome.generation, Generation.NEW)
        self.assertEqual(effects.execution_count("r1", 1), 1)

    def test_crash_between_effect_and_commit_executes_effect_once(self):
        old, new, router, effects, migrator = build_stack()
        start_run(old, router, "r1")
        worker = StepWorker("w1", router, effects)
        route = router.route("r1")
        lease = old.acquire_lease("r1", "w1", route)
        self.assertTrue(old.reserve_effect("r1#step0", "w1"))
        checksum = effects.execute("r1", 0)
        old.release_lease("r1", "w1")

        outcome = worker.execute_next_step("r1", self.TOTAL_STEPS, now_ms=5)
        self.assertFalse(outcome.side_effect_executed)
        record = old.read_run("r1")
        self.assertEqual(record.steps[0].checksum, checksum)
        self.assertEqual(effects.execution_count("r1", 0), 1)

    def test_new_runs_after_cutover_open_land_on_new_store(self):
        old, new, router, effects, migrator = build_stack()
        start_run(old, router, "legacy")
        migrator.backfill_baseline()
        migrator.cutover()

        record = new.create_run("fresh", now_ms=1)
        pin = router.admit_run("fresh", record)
        self.assertEqual(pin.generation, Generation.NEW)
        worker = StepWorker("w1", router, effects)
        outcome = worker.execute_next_step(
            "fresh", self.TOTAL_STEPS, now_ms=2
        )
        self.assertEqual(outcome.generation, Generation.NEW)
        self.assertEqual(new.run_count(), 2)
        self.assertNotIn("fresh", {r.run_id for r in old.scan_runs()})

    def test_concurrent_workers_never_duplicate_a_step(self):
        old, new, router, effects, migrator = build_stack()
        start_run(old, router, "r1")
        errors = []

        def drive(worker_id):
            worker = StepWorker(worker_id, router, effects)
            try:
                for i in range(self.TOTAL_STEPS):
                    worker.execute_next_step(
                        "r1", self.TOTAL_STEPS, now_ms=i
                    )
            except Exception as exc:  # pragma: no cover - assertion aid
                errors.append(exc)

        threads = [
            threading.Thread(target=drive, args=(f"w{i}",))
            for i in range(6)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        for i in range(self.TOTAL_STEPS):
            self.assertEqual(effects.execution_count("r1", i), 1)


if __name__ == "__main__":
    unittest.main()
