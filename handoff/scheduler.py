from __future__ import annotations

import heapq
import threading
import uuid
import time
from collections.abc import Callable
from typing import Any

from .model import ClaimToken, HandoffMode, HandoffReport, Priority, Task, TaskState


class HandoffError(RuntimeError):
    """Base class for scheduler protocol errors."""


class UnknownDomainError(HandoffError):
    pass


class StaleClaimError(HandoffError):
    """A completion did not match the active fenced claim."""


TaskHandler = Callable[[Task], Any]


class HandoffScheduler:
    """Thread-safe two-domain queue with exactly-once claim semantics.

    All mutable queue ownership decisions happen while holding one condition
    lock.  A claim changes ``QUEUED -> CLAIMED`` and allocates a fresh fence
    and token in the same critical section.  A handoff moves only tasks still
    in ``QUEUED`` state; active claims are never copied or requeued.
    """

    def __init__(
        self,
        clock: Callable[[], float] | None = None,
        id_factory: Callable[[], str] | None = None,
        low_aging_seconds: float = 10.0,
    ) -> None:
        self._clock = clock or time.perf_counter
        self._id_factory = id_factory or (lambda: uuid.uuid4().hex)
        self._low_aging_seconds = low_aging_seconds
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._tasks: dict[str, Task] = {}
        self._heaps: dict[str, list[tuple[int, int, str]]] = {}
        self._active_claims: dict[str, ClaimToken] = {}
        self._handoffs: list[HandoffReport] = []
        self._handoff_by_id: dict[str, HandoffReport] = {}
        self._sequence = 0
        self._next_aging_at: float | None = None
        self._shutdown = False

    def add_domain(self, domain: str) -> None:
        if not domain or not isinstance(domain, str):
            raise ValueError("domain must be a non-empty string")
        with self._condition:
            self._heaps.setdefault(domain, [])
            self._condition.notify_all()

    def submit(
        self,
        task_id: str | None = None,
        *,
        priority: Priority = Priority.NORMAL,
        domain: str = "default",
        payload: Any = None,
        phase: str = "default",
        enqueued_at: float | None = None,
    ) -> Task:
        with self._condition:
            if domain not in self._heaps:
                raise UnknownDomainError(f"unknown scheduling domain: {domain}")
            if task_id is None:
                task_id = f"task-{self._id_factory()}"
            if task_id in self._tasks:
                raise ValueError(f"duplicate task id: {task_id}")

            now = self._clock() if enqueued_at is None else enqueued_at
            self._sequence += 1
            task = Task(
                task_id=task_id,
                priority=priority,
                enqueued_at=now,
                payload=payload,
                phase=phase,
                sequence=self._sequence,
                owner_domain=domain,
            )
            if priority is Priority.LOW and self._low_aging_seconds > 0:
                task.promotion_due_at = now + self._low_aging_seconds
                if self._next_aging_at is None or task.promotion_due_at < self._next_aging_at:
                    self._next_aging_at = task.promotion_due_at

            self._tasks[task_id] = task
            rank = self._sort_rank_locked(task, now)
            heapq.heappush(self._heaps[domain], (rank, task.sequence, task.task_id))
            self._condition.notify_all()
            return task

    def _sort_rank_locked(self, task: Task, now: float) -> int:
        if (
            task.priority is Priority.LOW
            and self._low_aging_seconds > 0
            and task.enqueued_at + self._low_aging_seconds <= now
        ):
            # Aging reaches the allowed ten-second boundary and gives the
            # promoted low task precedence over ordinary high backlog.
            return -1
        return task.priority.value

    def _rebuild_aging_locked(self, now: float) -> None:
        if self._next_aging_at is None or now < self._next_aging_at:
            return

        for domain, heap in self._heaps.items():
            rebuilt: list[tuple[int, int, str]] = []
            for _old_rank, sequence, task_id in heap:
                task = self._tasks.get(task_id)
                if (
                    task is not None
                    and task.state is TaskState.QUEUED
                    and task.owner_domain == domain
                ):
                    rebuilt.append((self._sort_rank_locked(task, now), sequence, task_id))
            heap[:] = rebuilt
            heapq.heapify(heap)

        future_due = [
            task.promotion_due_at
            for task in self._tasks.values()
            if (
                task.state is TaskState.QUEUED
                and task.priority is Priority.LOW
                and task.promotion_due_at is not None
                and task.promotion_due_at > now
            )
        ]
        self._next_aging_at = min(future_due, default=None)

    def _claim_locked(self, domain: str, worker_id: str, now: float) -> ClaimToken | None:
        heap = self._heaps[domain]
        self._rebuild_aging_locked(now)

        while heap:
            _rank, _sequence, task_id = heap[0]
            task = self._tasks.get(task_id)
            if (
                task is None
                or task.state is not TaskState.QUEUED
                or task.owner_domain != domain
            ):
                heapq.heappop(heap)
                continue

            heapq.heappop(heap)
            task.fence += 1
            claim = ClaimToken(
                task_id=task.task_id,
                domain=domain,
                worker_id=worker_id,
                fence=task.fence,
                token=self._id_factory(),
                claimed_at=now,
            )
            task.state = TaskState.CLAIMED
            task.claim = claim
            task.claimed_at = now
            self._active_claims[task.task_id] = claim
            return claim
        return None

    def claim(self, domain: str, worker_id: str, timeout: float = 0.01) -> ClaimToken | None:
        if domain not in self._heaps:
            raise UnknownDomainError(f"unknown scheduling domain: {domain}")
        deadline = self._clock() + max(0.0, timeout)

        with self._condition:
            while not self._shutdown:
                now = self._clock()
                claim = self._claim_locked(domain, worker_id, now)
                if claim is not None:
                    return claim
                remaining = deadline - now
                if remaining <= 0:
                    return None
                self._condition.wait(min(0.005, remaining))
        return None

    def complete(self, claim: ClaimToken, *, result: Any = None, error: str | None = None) -> Task:
        with self._condition:
            task = self._tasks.get(claim.task_id)
            active = self._active_claims.get(claim.task_id)
            if task is None or active is None or task.claim != claim:
                raise StaleClaimError(f"stale or unknown claim for {claim.task_id}")
            if task.state is not TaskState.CLAIMED:
                raise StaleClaimError(f"task {claim.task_id} is {task.state.value}")

            task.state = TaskState.COMPLETED if error is None else TaskState.FAILED
            task.completed_at = self._clock()
            task.result = result
            task.error = error
            self._active_claims.pop(task.task_id, None)
            self._condition.notify_all()
            return task

    def fail_claim(self, claim: ClaimToken, error: str) -> Task:
        return self.complete(claim, error=error)

    def handoff(
        self,
        source_domain: str,
        target_domain: str,
        mode: HandoffMode | str = HandoffMode.DRAIN,
        handoff_id: str | None = None,
    ) -> HandoffReport:
        if source_domain == target_domain:
            raise HandoffError("handoff requires two distinct domains")
        if source_domain not in self._heaps or target_domain not in self._heaps:
            raise UnknownDomainError("handoff source and target must be registered")
        mode_value = mode.value if isinstance(mode, HandoffMode) else HandoffMode(mode).value
        report_id = handoff_id or f"handoff-{self._id_factory()}"
        started_at = self._clock()

        with self._condition:
            existing = self._handoff_by_id.get(report_id)
            if existing is not None:
                return existing

            self._rebuild_aging_locked(started_at)
            source_heap = self._heaps[source_domain]
            moved: list[tuple[int, int, str]] = []
            retained: list[tuple[int, int, str]] = []

            for old_rank, sequence, task_id in source_heap:
                task = self._tasks.get(task_id)
                if (
                    task is not None
                    and task.state is TaskState.QUEUED
                    and task.owner_domain == source_domain
                ):
                    moved.append((self._sort_rank_locked(task, started_at), sequence, task_id))
                    task.owner_domain = target_domain
                else:
                    retained.append((old_rank, sequence, task_id))

            source_heap[:] = retained
            target_heap = self._heaps[target_domain]
            target_heap.extend(moved)
            heapq.heapify(target_heap)

            finished_at = self._clock()
            report = HandoffReport(
                handoff_id=report_id,
                source_domain=source_domain,
                target_domain=target_domain,
                mode=mode_value,
                transferred=len(moved),
                duration_s=max(0.0, finished_at - started_at),
                started_at=started_at,
                finished_at=finished_at,
            )
            self._handoffs.append(report)
            self._handoff_by_id[report_id] = report
            self._condition.notify_all()
            return report

    def wake_all(self) -> None:
        with self._condition:
            self._condition.notify_all()

    def shutdown(self) -> None:
        with self._condition:
            self._shutdown = True
            self._condition.notify_all()

    def get_task(self, task_id: str) -> Task:
        with self._lock:
            return self._tasks[task_id]

    def handoff_reports(self) -> list[HandoffReport]:
        with self._lock:
            return list(self._handoffs)

    def queue_size(self, domain: str) -> int:
        with self._lock:
            return len(self._heaps[domain])

    def active_count(self, domain: str | None = None) -> int:
        with self._lock:
            if domain is None:
                return len(self._active_claims)
            return sum(
                1 for claim in self._active_claims.values() if claim.domain == domain
            )

    def completed_count(self) -> int:
        with self._lock:
            return sum(task.state is TaskState.COMPLETED for task in self._tasks.values())

    def terminal_count(self) -> int:
        with self._lock:
            return sum(
                task.state in (TaskState.COMPLETED, TaskState.FAILED)
                for task in self._tasks.values()
            )

    def wait_until_complete(self, timeout: float = 10.0, poll_interval: float = 0.002) -> bool:
        deadline = self._clock() + timeout
        with self._condition:
            while True:
                if self._tasks and all(
                    task.state is TaskState.COMPLETED for task in self._tasks.values()
                ):
                    return True
                remaining = deadline - self._clock()
                if remaining <= 0:
                    return False
                self._condition.wait(min(poll_interval, remaining))


class WorkerPool:
    """A small real-thread execution pool bound to one scheduling domain."""

    def __init__(
        self,
        scheduler: HandoffScheduler,
        domain: str,
        worker_count: int = 4,
        handler: TaskHandler | None = None,
        claim_timeout: float = 0.01,
    ) -> None:
        if worker_count < 1:
            raise ValueError("worker_count must be positive")
        self.scheduler = scheduler
        self.domain = domain
        self.worker_count = worker_count
        self.handler = handler or (lambda task: None)
        self.claim_timeout = claim_timeout
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self.errors: list[str] = []

    def start(self) -> None:
        if self._threads:
            return
        self._stop.clear()
        for index in range(self.worker_count):
            worker_id = f"{self.domain}-worker-{index}"
            thread = threading.Thread(
                target=self._run, name=worker_id, args=(worker_id,), daemon=True
            )
            thread.start()
            self._threads.append(thread)

    def _run(self, worker_id: str) -> None:
        while not self._stop.is_set():
            try:
                claim = self.scheduler.claim(
                    self.domain, worker_id, timeout=self.claim_timeout
                )
            except Exception as exc:  # pragma: no cover - defensive thread boundary
                self.errors.append(f"{worker_id}: claim failed: {type(exc).__name__}: {exc}")
                return
            if claim is None:
                continue

            task = self.scheduler.get_task(claim.task_id)
            try:
                result = self.handler(task)
                self.scheduler.complete(claim, result=result)
            except Exception as exc:
                self.errors.append(
                    f"{worker_id}: execution failed for {claim.task_id}: "
                    f"{type(exc).__name__}: {exc}"
                )
                try:
                    self.scheduler.fail_claim(claim, f"{type(exc).__name__}: {exc}")
                except StaleClaimError:
                    pass

    def stop(self, timeout: float = 2.0) -> bool:
        self._stop.set()
        self.scheduler.wake_all()
        for thread in self._threads:
            thread.join(timeout)
        alive = [thread.name for thread in self._threads if thread.is_alive()]
        return not alive

    def join(self, timeout: float | None = None) -> None:
        for thread in self._threads:
            thread.join(timeout)
