import threading
import unittest

from workflow_migration import (
    EffectRegistry,
    Generation,
    MigrationConfig,
    Migrator,
    RouteRegistry,
    Router,
    StepWorker,
)
from workflow_migration.store import CoordinatorStore


class ConcurrentCutoverTests(unittest.TestCase):
    RUNS = 120
    STEPS = 6
    WORKERS = 8

    def test_workers_drive_runs_while_cutover_runs(self):
        old = CoordinatorStore("old", Generation.OLD)
        new = CoordinatorStore("new", Generation.NEW)
        router = Router(old, new, RouteRegistry())
        effects = EffectRegistry()
        migrator = Migrator(
            old, new, router,
            MigrationConfig(lease_drain_timeout_s=5.0),
        )

        run_ids = []
        for index in range(self.RUNS):
            run_id = f"c-{index:04d}"
            router.admit_run(run_id, old.create_run(run_id, now_ms=0))
            run_ids.append(run_id)

        migrator.backfill_baseline()
        errors = []
        stop = threading.Event()

        def drive(worker_id):
            worker = StepWorker(f"cw-{worker_id}", router, effects)
            cursor = worker_id
            try:
                while not stop.is_set():
                    run_id = run_ids[cursor % len(run_ids)]
                    outcome = worker.execute_next_step(
                        run_id, self.STEPS, now_ms=1
                    )
                    if outcome.step_index is None:
                        cursor += self.WORKERS
                    if cursor > len(run_ids) * self.STEPS * 2:
                        return
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [
            threading.Thread(target=drive, args=(i,))
            for i in range(self.WORKERS)
        ]
        for thread in threads:
            thread.start()

        migrator.cutover()

        # Drain remaining steps exclusively through the NEW generation.
        finisher = StepWorker("finisher", router, effects)
        for run_id in run_ids:
            for _ in range(self.STEPS + 1):
                outcome = finisher.execute_next_step(
                    run_id, self.STEPS, now_ms=2
                )
                self.assertEqual(outcome.generation, Generation.NEW)
                if outcome.step_index is None:
                    break

        stop.set()
        for thread in threads:
            thread.join(timeout=5)
        self.assertEqual(errors, [])

        for run_id in run_ids:
            record = new.read_run(run_id)
            self.assertTrue(record.done, run_id)
            self.assertEqual(set(record.steps), set(range(self.STEPS)))
            for step_index in range(self.STEPS):
                self.assertEqual(
                    effects.execution_count(run_id, step_index), 1
                )
            self.assertEqual(
                router.route(run_id).generation, Generation.NEW
            )


if __name__ == "__main__":
    unittest.main()
