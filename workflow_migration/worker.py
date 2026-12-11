"""Workflow step executor.

The worker is the only component allowed to run side effects and to write
step records.  Each step transition goes through the same fixed sequence:

    route -> lease -> read run -> reserve effect id -> execute side effect
          -> conditional step commit -> release lease

The effect-id reservation makes the side effect at-most-once even when the
process crashes between execution and commit: a retry observes the reserved
id, skips re-execution, and only re-drives the (idempotent) commit.
"""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass
from typing import Optional

from .model import (
    Generation,
    MigrationError,
    RunRecord,
    StaleGenerationError,
    StepRecord,
)
from .router import Router
from .store import CoordinatorStore

@dataclass
class StepOutcome:
    run_id: str
    step_index: Optional[int]
    generation: Generation
    side_effect_executed: bool
    stale_retries: int


class EffectRegistry:
    """Test/observability ledger of real side-effect executions."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._executed: dict[tuple[str, int], int] = {}

    def execute(self, run_id: str, step_index: int) -> str:
        key = (run_id, step_index)
        with self._lock:
            count = self._executed.get(key, 0)
            if count:
                raise MigrationError(
                    f"duplicate side effect for {key}: {count + 1}"
                )
            self._executed[key] = count + 1
        digest = hashlib.sha256(f"{run_id}:{step_index}".encode()).hexdigest()
        return digest

    def execution_count(self, run_id: str, step_index: int) -> int:
        with self._lock:
            return self._executed.get((run_id, step_index), 0)

    def total_executions(self) -> int:
        with self._lock:
            return sum(self._executed.values())


class StepWorker:
    def __init__(
        self,
        worker_id: str,
        router: Router,
        effects: EffectRegistry,
        max_stale_retries: int = 8,
    ) -> None:
        self.worker_id = worker_id
        self._router = router
        self._effects = effects
        self._max_stale_retries = max_stale_retries
        self.cas_retries = 0
        self.stale_retries = 0

    def _store(self, generation: Generation) -> CoordinatorStore:
        return self._router.store_for(generation)

    def execute_next_step(
        self,
        run_id: str,
        total_steps: int,
        now_ms: int,
    ) -> StepOutcome:
        stale_retries = 0
        while True:
            route = self._router.route(run_id)
            store = self._store(route.generation)
            try:
                outcome = self._attempt(
                    run_id, total_steps, now_ms, store, route
                )
                outcome.stale_retries = stale_retries
                self.stale_retries += stale_retries
                return outcome
            except StaleGenerationError:
                stale_retries += 1
                if stale_retries > self._max_stale_retries:
                    raise

    def _attempt(
        self,
        run_id: str,
        total_steps: int,
        now_ms: int,
        store: CoordinatorStore,
        route,
    ) -> StepOutcome:
        lease = self._acquire_with_wait(store, run_id, route)
        try:
            record = store.get_run(run_id, route)
            if record.done:
                return StepOutcome(
                    run_id, None, route.generation, False, 0
                )
            next_index = (
                max(record.steps) + 1 if record.steps else 0
            )
            if next_index >= total_steps:
                record.done = True
                record.updated_at_ms = now_ms
                store.put_run(record, lease.run_version, route)
                return StepOutcome(run_id, None, route.generation, False, 0)

            effect_id = f"{run_id}#step{next_index}"
            owns_effect = store.reserve_effect(effect_id, self.worker_id)
            if owns_effect:
                checksum = self._effects.execute(run_id, next_index)
            else:
                # Crash recovery: the side effect already happened, only the
                # commit may still be missing. Never execute it twice.
                checksum = hashlib.sha256(
                    f"{run_id}:{next_index}".encode()
                ).hexdigest()

            step = StepRecord(
                step_index=next_index,
                attempt=1,
                effect_id=effect_id,
                checksum=checksum,
                completed_at_ms=now_ms,
            )
            committed = self._commit_step(
                run_id, record, step, store, route
            )
            return StepOutcome(
                run_id, next_index, route.generation, owns_effect, 0
            ) if committed else StepOutcome(
                run_id, next_index, route.generation, False, 0
            )
        finally:
            store.release_lease(run_id, self.worker_id)

    def _acquire_with_wait(self, store, run_id, route):
        for _ in range(50):
            try:
                return store.acquire_lease(run_id, self.worker_id, route)
            except MigrationError:
                time.sleep(0.002)
        raise MigrationError(f"lease for {run_id!r} not acquired in time")

    def _commit_step(
        self,
        run_id: str,
        record: RunRecord,
        step: StepRecord,
        store: CoordinatorStore,
        route,
    ) -> bool:
        expected = record.version
        for _ in range(4):
            try:
                if step.step_index in record.steps:
                    return False
                record.steps[step.step_index] = step
                record.updated_at_ms = step.completed_at_ms
                store.put_run(record, expected, route)
                return True
            except MigrationError:
                self.cas_retries += 1
                fresh = store.get_run(run_id, route)
                if step.step_index in fresh.steps:
                    return False
                expected = fresh.version
                record = fresh
                record.steps[step.step_index] = step
        raise MigrationError(f"step commit did not converge for {run_id}")
