"""Thread-safe dynamic memory quota negotiation kernel."""

from __future__ import annotations

import heapq
import threading
import time
from dataclasses import asdict, dataclass, replace
from typing import Any, Callable

from .errors import InvalidMemoryRequest, InvariantViolation, QuotaRejected
from .models import (
    Allocation,
    AllocationResult,
    AllocationStatus,
    Checkpoint,
    NegotiationResult,
    NegotiationStatus,
    NegotiationTiming,
    Priority,
    RestoreResult,
    Task,
    TaskState,
)


@dataclass(frozen=True)
class Event:
    seq: int
    ts: float
    kind: str
    task_id: str | None
    details: dict[str, Any]


@dataclass(frozen=True)
class AuditReport:
    hard_capacity_bytes: int
    total_limit_bytes: int
    total_active_bytes: int
    total_checkpoint_bytes: int
    free_quota_bytes: int
    task_count: int
    allocation_count: int
    checkpoint_count: int
    queued_count: int
    max_pause_seconds: float
    violations: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return not self.violations

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _positive_bytes(value: int, name: str = "bytes") -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidMemoryRequest(f"{name} must be an integer number of bytes")
    if value <= 0:
        raise InvalidMemoryRequest(f"{name} must be positive, got {value}")
    return value


class MemoryCoordinator:
    """Coordinate quotas and memory leases for many task processes.

    All mutable state is guarded by one re-entrant lock.  A quota change is
    planned as a dry run first and then applied as one in-lock transaction.
    The planner never commits a transfer that would leave a donor's active
    allocations above its new limit.
    """

    def __init__(
        self,
        hard_capacity_bytes: int,
        *,
        clock: Callable[[], float] | None = None,
        timing: NegotiationTiming | None = None,
        pause_budget_seconds: float = 30.0,
        record_events: bool = True,
    ) -> None:
        self.hard_capacity_bytes = _positive_bytes(
            hard_capacity_bytes, "hard_capacity_bytes"
        )
        if not 0.0 < float(pause_budget_seconds) <= 30.0:
            raise InvalidMemoryRequest("pause_budget_seconds must be in (0, 30]")
        self._clock: Callable[[], float] = clock if clock is not None else time.monotonic
        self.timing = timing or NegotiationTiming()
        self.default_pause_budget_seconds = float(pause_budget_seconds)
        self.record_events = record_events

        self._lock = threading.RLock()
        self._tasks: dict[str, Task] = {}
        self._allocations: dict[str, Allocation] = {}
        self._checkpoints: dict[str, Checkpoint] = {}
        self._active_bytes: dict[str, int] = {}
        self._active_ids: dict[str, set[str]] = {}
        self._events: list[Event] = []
        self._queue: list[tuple[Any, ...]] = []
        self._event_seq = 0
        self._id_seq = 0
        self._queue_seq = 0

    def _now(self, now: float | None = None) -> float:
        return float(self._clock() if now is None else now)

    def _next_id(self, prefix: str) -> str:
        self._id_seq += 1
        return f"{prefix}-{self._id_seq:08d}"

    def _emit(
        self,
        kind: str,
        task_id: str | None = None,
        *,
        now: float | None = None,
        **details: Any,
    ) -> Event | None:
        self._event_seq += 1
        event = Event(
            seq=self._event_seq,
            ts=self._now(now),
            kind=kind,
            task_id=task_id,
            details=details,
        )
        if self.record_events:
            self._events.append(event)
        return event

    @property
    def events(self) -> tuple[Event, ...]:
        with self._lock:
            return tuple(self._events)

    def register_task(
        self,
        task_id: str,
        initial_limit_bytes: int,
        *,
        priority: Priority | int = Priority.NORMAL,
        max_limit_bytes: int | None = None,
        confirmed: bool = True,
        preemptible: bool = True,
        pause_budget_seconds: float | None = None,
        now: float | None = None,
    ) -> Task:
        if not isinstance(task_id, str) or not task_id.strip():
            raise InvalidMemoryRequest("task_id must be a non-empty string")
        initial = _positive_bytes(initial_limit_bytes, "initial_limit_bytes")
        if initial > self.hard_capacity_bytes:
            raise InvalidMemoryRequest("initial limit exceeds hard capacity")
        if isinstance(priority, Priority):
            task_priority = priority
        else:
            task_priority = Priority(int(priority))
        maximum = initial if max_limit_bytes is None else _positive_bytes(
            max_limit_bytes, "max_limit_bytes"
        )
        if maximum < initial or maximum > self.hard_capacity_bytes:
            raise InvalidMemoryRequest("max_limit must satisfy initial <= max <= hard")
        budget = (
            self.default_pause_budget_seconds
            if pause_budget_seconds is None
            else float(pause_budget_seconds)
        )
        if not 0.0 < budget <= 30.0:
            raise InvalidMemoryRequest("task pause budget must be in (0, 30]")

        timestamp = self._now(now)
        with self._lock:
            if task_id in self._tasks:
                raise InvalidMemoryRequest(f"task already registered: {task_id}")
            current_total = sum(task.limit_bytes for task in self._tasks.values())
            if current_total + initial > self.hard_capacity_bytes:
                raise QuotaRejected(
                    "registration would exceed the global hard capacity",
                    reason="hard_capacity",
                    retryable=False,
                )
            task = Task(
                id=task_id,
                priority=task_priority,
                limit_bytes=initial,
                max_limit_bytes=maximum,
                state=TaskState.ACTIVE,
                confirmed=bool(confirmed),
                created_at=timestamp,
                updated_at=timestamp,
                preemptible=bool(preemptible),
                pause_budget_seconds=budget,
            )
            self._tasks[task_id] = task
            self._active_bytes[task_id] = 0
            self._active_ids[task_id] = set()
            self._emit(
                "task_registered",
                task_id,
                now=timestamp,
                priority=task_priority.name,
                initial_limit_bytes=initial,
                max_limit_bytes=maximum,
                confirmed=task.confirmed,
            )
            return replace(task)

    def get_task(self, task_id: str) -> Task:
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                raise InvalidMemoryRequest(f"unknown task: {task_id}")
            return replace(task)

    def list_tasks(self) -> tuple[Task, ...]:
        with self._lock:
            return tuple(replace(task) for task in self._tasks.values())

    def get_allocation(self, allocation_id: str) -> Allocation:
        with self._lock:
            allocation = self._allocations.get(allocation_id)
            if allocation is None:
                raise InvalidMemoryRequest(f"unknown allocation: {allocation_id}")
            return allocation

    def _active_bytes_for(self, task_id: str) -> int:
        return self._active_bytes.get(task_id, 0)

    def audit(self, now: float | None = None) -> AuditReport:
        violations: list[str] = []
        with self._lock:
            total_limit = sum(task.limit_bytes for task in self._tasks.values())
            total_active = sum(self._active_bytes.values())
            total_checkpoint = sum(checkpoint.bytes for checkpoint in self._checkpoints.values())

            if total_limit > self.hard_capacity_bytes:
                violations.append(
                    f"sum(limit)={total_limit} exceeds hard={self.hard_capacity_bytes}"
                )
            if total_active > total_limit:
                violations.append(
                    f"active memory={total_active} exceeds total limits={total_limit}"
                )

            for task in self._tasks.values():
                if not 0 <= task.limit_bytes <= task.max_limit_bytes <= self.hard_capacity_bytes:
                    violations.append(f"task {task.id} has unsafe limits: {task.limit_bytes}")
                counter = self._active_bytes.get(task.id, 0)
                calculated = sum(
                    allocation.bytes
                    for allocation in self._allocations.values()
                    if allocation.task_id == task.id
                    and allocation.status == AllocationStatus.ACTIVE
                )
                if counter != calculated:
                    violations.append(
                        f"task {task.id} active counter {counter} != ledger {calculated}"
                    )
                if counter > task.limit_bytes:
                    violations.append(
                        f"task {task.id} active {counter} exceeds limit {task.limit_bytes}"
                    )
                ledger_ids = {
                    allocation.id
                    for allocation in self._allocations.values()
                    if allocation.task_id == task.id
                    and allocation.status == AllocationStatus.ACTIVE
                }
                if self._active_ids.get(task.id, set()) != ledger_ids:
                    violations.append(f"task {task.id} active allocation set is inconsistent")

                for checkpoint_id in task.checkpoint_ids:
                    checkpoint = self._checkpoints.get(checkpoint_id)
                    if checkpoint is None:
                        violations.append(f"task {task.id} references missing checkpoint {checkpoint_id}")
                        continue
                    checkpoint_total = 0
                    for allocation_id in checkpoint.allocation_ids:
                        allocation = self._allocations.get(allocation_id)
                        if allocation is None:
                            violations.append(f"checkpoint {checkpoint_id} missing allocation {allocation_id}")
                            continue
                        if allocation.checkpoint_id != checkpoint_id:
                            violations.append(
                                f"allocation {allocation_id} has checkpoint {allocation.checkpoint_id}"
                            )
                        if checkpoint.restored_at is None:
                            if allocation.status is not AllocationStatus.CHECKPOINTED:
                                violations.append(
                                    f"active checkpoint {checkpoint_id} allocation {allocation_id} "
                                    f"has status {allocation.status.value}"
                                )
                        elif allocation.status not in (
                            AllocationStatus.RESTORED,
                            AllocationStatus.RELEASED,
                        ):
                            violations.append(
                                f"restored checkpoint {checkpoint_id} allocation {allocation_id} "
                                f"has status {allocation.status.value}"
                            )
                        checkpoint_total += allocation.bytes
                    if checkpoint_total != checkpoint.bytes:
                        violations.append(
                            f"checkpoint {checkpoint_id} bytes {checkpoint.bytes} != records {checkpoint_total}"
                        )

            for allocation in self._allocations.values():
                if allocation.task_id not in self._tasks:
                    violations.append(f"allocation {allocation.id} references unknown task")

            max_pause = max((task.max_pause_seconds for task in self._tasks.values()), default=0.0)
            timestamp = self._now(now)
            for task in self._tasks.values():
                if task.state == TaskState.PAUSED and task.paused_at is not None:
                    open_duration = max(0.0, timestamp - task.paused_at)
                    max_pause = max(max_pause, min(open_duration, task.pause_budget_seconds))
                    if open_duration > task.pause_budget_seconds + 1e-9:
                        violations.append(
                            f"task {task.id} paused for {open_duration:.3f}s beyond budget"
                        )

            return AuditReport(
                hard_capacity_bytes=self.hard_capacity_bytes,
                total_limit_bytes=total_limit,
                total_active_bytes=total_active,
                total_checkpoint_bytes=total_checkpoint,
                free_quota_bytes=self.hard_capacity_bytes - total_limit,
                task_count=len(self._tasks),
                allocation_count=len(self._allocations),
                checkpoint_count=len(self._checkpoints),
                queued_count=len(self._queue),
                max_pause_seconds=max_pause,
                violations=tuple(violations),
            )

    def verify_invariants(self, now: float | None = None) -> AuditReport:
        report = self.audit(now)
        if not report.passed:
            raise InvariantViolation("; ".join(report.violations))
        return report

    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        report = self.audit(now)
        return {
            **report.to_dict(),
            "tasks": [
                {
                    "id": task.id,
                    "priority": task.priority.name,
                    "state": task.state.value,
                    "limit_bytes": task.limit_bytes,
                    "max_limit_bytes": task.max_limit_bytes,
                    "active_bytes": self._active_bytes.get(task.id, 0),
                    "generation": task.generation,
                    "pause_count": task.pause_count,
                    "max_pause_seconds": task.max_pause_seconds,
                    "checkpoint_count": len(task.checkpoint_ids),
                    "confirmed": task.confirmed,
                }
                for task in self._tasks.values()
            ],
        }

    def _require_task(self, task_id: str) -> Task:
        task = self._tasks.get(task_id)
        if task is None:
            raise InvalidMemoryRequest(f"unknown task: {task_id}")
        return task

    def _grant_locked(
        self,
        task: Task,
        amount: int,
        allocation_id: str,
        timestamp: float,
    ) -> Allocation:
        self._id_seq += 1
        allocation = Allocation(
            id=allocation_id,
            task_id=task.id,
            bytes=amount,
            status=AllocationStatus.ACTIVE,
            created_seq=self._id_seq,
        )
        self._allocations[allocation_id] = allocation
        self._active_bytes[task.id] = self._active_bytes.get(task.id, 0) + amount
        self._active_ids.setdefault(task.id, set()).add(allocation_id)
        self._emit(
            "allocation_granted",
            task.id,
            now=timestamp,
            allocation_id=allocation_id,
            bytes=amount,
            limit_bytes=task.limit_bytes,
        )
        return allocation

    def allocate(
        self,
        task_id: str,
        amount: int,
        request_id: str | None = None,
        *,
        now: float | None = None,
    ) -> AllocationResult:
        """Grant ``amount`` bytes, triggering one atomic negotiation if needed.

        A retryable ``QuotaRejected`` means current contenders must release
        memory or the queue must be reconciled.  Requests larger than a task's
        configured maximum or the global hard ceiling are terminal.
        """
        amount = _positive_bytes(amount, "amount")
        timestamp = self._now(now)
        allocation_id = request_id or self._next_id("alloc")

        with self._lock:
            task = self._require_task(task_id)
            if task.state == TaskState.COMPLETED:
                raise QuotaRejected(
                    f"task {task_id} is completed",
                    reason="task_completed",
                    retryable=False,
                )
            if task.state == TaskState.PAUSED:
                raise QuotaRejected(
                    f"task {task_id} is paused and cannot receive new leases",
                    reason="task_paused",
                    retryable=True,
                )

            existing = self._allocations.get(allocation_id)
            if existing is not None:
                if existing.task_id != task_id or existing.bytes != amount:
                    raise InvalidMemoryRequest(
                        f"request_id {allocation_id} was used for a different request"
                    )
                return AllocationResult(
                    request_id=allocation_id,
                    task_id=task_id,
                    granted_bytes=existing.bytes,
                    status=existing.status.value,
                    allocation_id=existing.id,
                    limit_bytes=task.limit_bytes,
                )

            available = task.limit_bytes - self._active_bytes_for(task_id)
            if amount <= available:
                allocation = self._grant_locked(task, amount, allocation_id, timestamp)
                return AllocationResult(
                    request_id=allocation_id,
                    task_id=task_id,
                    granted_bytes=amount,
                    status="granted",
                    allocation_id=allocation.id,
                    limit_bytes=task.limit_bytes,
                )

            if amount > task.max_limit_bytes:
                raise QuotaRejected(
                    f"single request {amount} exceeds task {task_id} max {task.max_limit_bytes}",
                    reason="beyond_task_max",
                    retryable=False,
                )

            required_target = self._active_bytes_for(task_id) + amount
            if required_target > task.max_limit_bytes:
                raise QuotaRejected(
                    f"task {task_id} is at its max limit while serving {amount} bytes",
                    reason="task_max_at_capacity",
                    retryable=True,
                )

            negotiation = self._commit_increase_locked(
                task,
                required_target,
                allocation_id,
                reason="allocation",
                now=timestamp,
            )
            if negotiation.status is not NegotiationStatus.COMMITTED:
                raise QuotaRejected(
                    negotiation.reason or "memory negotiation failed",
                    reason=negotiation.reason or "insufficient_capacity",
                    retryable=True,
                )

            allocation = self._grant_locked(task, amount, allocation_id, timestamp)
            return AllocationResult(
                request_id=allocation_id,
                task_id=task_id,
                granted_bytes=amount,
                status="granted",
                allocation_id=allocation.id,
                limit_bytes=task.limit_bytes,
                negotiation=negotiation,
            )

    def release_allocation(self, allocation_id: str) -> bool:
        """Release an active lease or close a checkpointed lease record."""
        with self._lock:
            allocation = self._allocations.get(allocation_id)
            if allocation is None:
                raise InvalidMemoryRequest(f"unknown allocation: {allocation_id}")
            if allocation.status is AllocationStatus.RELEASED:
                return False

            if allocation.status is AllocationStatus.CHECKPOINTED:
                raise InvalidMemoryRequest(
                    "checkpointed allocation is owned by its checkpoint; "
                    "restore_checkpoint or retain the checkpoint"
                )

            if allocation.status is AllocationStatus.ACTIVE:
                current = self._active_bytes.get(allocation.task_id, 0)
                self._active_bytes[allocation.task_id] = max(0, current - allocation.bytes)
                self._active_ids.get(allocation.task_id, set()).discard(allocation_id)

            self._allocations[allocation_id] = replace(
                allocation, status=AllocationStatus.RELEASED
            )
            self._emit(
                "allocation_released",
                allocation.task_id,
                allocation_id=allocation_id,
                bytes=allocation.bytes,
                previous_status=allocation.status.value,
            )
            return True

    def request_limit(
        self,
        task_id: str,
        target_limit_bytes: int,
        request_id: str | None = None,
        *,
        now: float | None = None,
        enqueue: bool = True,
        deadline_seconds: float | None = None,
    ) -> NegotiationResult:
        """Negotiate a new dynamic limit without restarting the task."""
        target = _positive_bytes(target_limit_bytes, "target_limit_bytes")
        timestamp = self._now(now)
        request_id = request_id or self._next_id("neg")

        with self._lock:
            task = self._require_task(task_id)
            if target > task.max_limit_bytes or target > self.hard_capacity_bytes:
                raise InvalidMemoryRequest(
                    "target limit exceeds task maximum or global hard capacity"
                )

            if target == task.limit_bytes:
                return NegotiationResult(
                    request_id=request_id,
                    task_id=task_id,
                    status=NegotiationStatus.COMMITTED,
                    old_limit_bytes=task.limit_bytes,
                    new_limit_bytes=task.limit_bytes,
                    target_limit_bytes=target,
                    convergence_seconds=0.0,
                    reason="already_at_target",
                )

            if target < task.limit_bytes:
                active = self._active_bytes_for(task_id)
                if target < active:
                    raise QuotaRejected(
                        f"cannot lower {task_id} to {target} while {active} bytes active",
                        reason="unsafe_below_active",
                        retryable=False,
                    )
                old_limit = task.limit_bytes
                task.limit_bytes = target
                task.generation += 1
                task.updated_at = timestamp
                self._emit(
                    "quota_limit_lowered",
                    task_id,
                    now=timestamp,
                    request_id=request_id,
                    old_limit_bytes=old_limit,
                    new_limit_bytes=target,
                )
                return NegotiationResult(
                    request_id=request_id,
                    task_id=task_id,
                    status=NegotiationStatus.COMMITTED,
                    old_limit_bytes=old_limit,
                    new_limit_bytes=target,
                    target_limit_bytes=target,
                    convergence_seconds=self.timing.commit_seconds,
                )

            result = self._commit_increase_locked(
                task, target, request_id, reason="limit_request", now=timestamp
            )
            if result.status is NegotiationStatus.COMMITTED or not enqueue:
                if result.status is not NegotiationStatus.COMMITTED:
                    raise QuotaRejected(
                        result.reason or "negotiation failed",
                        reason=result.reason or "insufficient_capacity",
                        retryable=True,
                    )
                return result

            self._queue_seq += 1
            deadline_at = (
                timestamp + float(deadline_seconds)
                if deadline_seconds is not None
                else None
            )
            entry = (
                -int(task.priority),
                self._queue_seq,
                request_id,
                task_id,
                target,
                timestamp,
                deadline_at,
            )
            heapq.heappush(self._queue, entry)
            self._emit(
                "negotiation_queued",
                task_id,
                now=timestamp,
                request_id=request_id,
                target_limit_bytes=target,
                queue_position=self._queue_seq,
            )
            return replace(result, status=NegotiationStatus.QUEUED, queued_position=self._queue_seq)

    def reconcile(self, now: float | None = None) -> tuple[NegotiationResult, ...]:
        """Retry queued negotiations in priority then arrival order."""
        timestamp = self._now(now)
        results: list[NegotiationResult] = []
        remaining: list[tuple[Any, ...]] = []

        with self._lock:
            while self._queue:
                entry = heapq.heappop(self._queue)
                _, _, request_id, task_id, target, _, deadline_at = entry
                task = self._tasks.get(task_id)

                if deadline_at is not None and timestamp >= deadline_at:
                    result = NegotiationResult(
                        request_id=request_id,
                        task_id=task_id,
                        status=NegotiationStatus.REJECTED,
                        old_limit_bytes=task.limit_bytes if task else 0,
                        new_limit_bytes=task.limit_bytes if task else 0,
                        target_limit_bytes=target,
                        reason="queue_deadline_exceeded",
                    )
                    self._emit("negotiation_expired", task_id, now=timestamp, request_id=request_id)
                    results.append(result)
                    continue

                if task is None:
                    results.append(
                        NegotiationResult(
                            request_id=request_id,
                            task_id=task_id,
                            status=NegotiationStatus.REJECTED,
                            old_limit_bytes=0,
                            new_limit_bytes=0,
                            target_limit_bytes=target,
                            reason="task_missing",
                        )
                    )
                    continue

                if task.limit_bytes >= target:
                    results.append(
                        NegotiationResult(
                            request_id=request_id,
                            task_id=task_id,
                            status=NegotiationStatus.COMMITTED,
                            old_limit_bytes=task.limit_bytes,
                            new_limit_bytes=task.limit_bytes,
                            target_limit_bytes=target,
                            reason="already_satisfied",
                        )
                    )
                    continue

                result = self._commit_increase_locked(
                    task, target, request_id, reason="queued_negotiation", now=timestamp
                )
                results.append(result)
                if result.status is not NegotiationStatus.COMMITTED:
                    remaining.append(entry)

            self._queue = remaining
            heapq.heapify(self._queue)
            return tuple(results)

    def _commit_increase_locked(
        self,
        task: Task,
        target: int,
        request_id: str,
        *,
        reason: str,
        now: float,
    ) -> NegotiationResult:
        wall_start = time.perf_counter()
        plan = self._build_plan_locked(task, target, request_id)
        if not plan.feasible:
            return NegotiationResult(
                request_id=request_id,
                task_id=task.id,
                status=NegotiationStatus.REJECTED,
                old_limit_bytes=task.limit_bytes,
                new_limit_bytes=task.limit_bytes,
                target_limit_bytes=target,
                reason=plan.reason,
                wall_seconds=time.perf_counter() - wall_start,
            )
        result = self._apply_plan_locked(plan, now, reason=reason)
        return replace(result, wall_seconds=time.perf_counter() - wall_start)

    def _build_plan_locked(
        self, requester: Task, target: int, request_id: str
    ) -> "_QuotaPlan":
        old_limit = requester.limit_bytes
        delta = target - old_limit
        if delta <= 0:
            return _QuotaPlan(request_id, requester.id, old_limit, target, 0, [])

        total_limits = sum(task.limit_bytes for task in self._tasks.values())
        global_free = max(0, self.hard_capacity_bytes - total_limits)
        free_grant = min(delta, global_free)
        delta -= free_grant

        transfers: list[_Transfer] = []
        planned_reductions: dict[str, int] = {}
        donors = sorted(
            (task for task in self._tasks.values() if task.id != requester.id),
            key=lambda task: (int(task.priority), task.id),
        )

        for donor in donors:
            if delta <= 0:
                break
            planned_reduction = planned_reductions.get(donor.id, 0)
            effective_limit = donor.limit_bytes - planned_reduction
            active = self._active_bytes_for(donor.id)
            headroom = effective_limit - active
            if headroom <= 0:
                continue
            amount = min(delta, headroom)
            transfers.append(
                _Transfer(donor.id, amount, "idle_headroom", [], 0)
            )
            planned_reductions[donor.id] = planned_reduction + amount
            delta -= amount

        if delta > 0:
            preemptible = [
                donor
                for donor in donors
                if donor.priority < requester.priority and donor.preemptible
            ]
            preemptible.sort(key=lambda task: (int(task.priority), task.id))
            for donor in preemptible:
                if delta <= 0:
                    break
                planned_reduction = planned_reductions.get(donor.id, 0)
                effective_limit = donor.limit_bytes - planned_reduction
                active = self._active_bytes_for(donor.id)
                take = min(delta, effective_limit)
                if take <= 0:
                    continue
                selected_ids, checkpoint_bytes = self._select_allocations_locked(
                    donor.id, take
                )
                if checkpoint_bytes < take:
                    return _QuotaPlan(
                        request_id,
                        requester.id,
                        old_limit,
                        target,
                        free_grant,
                        transfers,
                        feasible=False,
                        reason="checkpoint_selection_inconsistent",
                    )
                transfers.append(
                    _Transfer(
                        donor.id,
                        take,
                        "preempt_checkpoint",
                        selected_ids,
                        checkpoint_bytes,
                    )
                )
                delta -= take

        if delta > 0:
            return _QuotaPlan(
                request_id,
                requester.id,
                old_limit,
                target,
                free_grant,
                transfers,
                feasible=False,
                reason="insufficient_reclaimable_capacity",
            )
        return _QuotaPlan(
            request_id, requester.id, old_limit, target, free_grant, transfers
        )

    def _select_allocations_locked(
        self, task_id: str, required_bytes: int
    ) -> tuple[list[str], int]:
        allocation_ids = sorted(
            self._active_ids.get(task_id, set()),
            key=lambda allocation_id: (
                self._allocations[allocation_id].bytes,
                allocation_id,
            ),
        )
        selected: list[str] = []
        total = 0
        for allocation_id in allocation_ids:
            selected.append(allocation_id)
            total += self._allocations[allocation_id].bytes
            if total >= required_bytes:
                break
        return selected, total

    def _apply_plan_locked(
        self,
        plan: "_QuotaPlan",
        now: float,
        *,
        reason: str,
    ) -> NegotiationResult:
        requester = self._tasks[plan.task_id]
        old_limit = requester.limit_bytes

        if plan.free_grant_bytes:
            requester.limit_bytes += plan.free_grant_bytes
            self._emit(
                "quota_free_granted",
                requester.id,
                now=now,
                request_id=plan.request_id,
                bytes=plan.free_grant_bytes,
                reason=reason,
            )

        transfer_total = 0
        checkpoint_total = 0
        preempted_tasks: list[str] = []

        for transfer in plan.transfers:
            donor = self._tasks[transfer.donor_id]
            donor.limit_bytes -= transfer.amount
            requester.limit_bytes += transfer.amount
            transfer_total += transfer.amount
            self._emit(
                "quota_transfer",
                donor.id,
                now=now,
                request_id=plan.request_id,
                to_task_id=requester.id,
                bytes=transfer.amount,
                transfer_kind=transfer.kind,
                reason=reason,
            )

            if not transfer.allocation_ids:
                continue

            if donor.state is not TaskState.PAUSED:
                donor.state = TaskState.PAUSED
                donor.paused_at = now
                donor.pause_deadline = now + donor.pause_budget_seconds
                donor.pause_count += 1
                self._emit(
                    "task_paused",
                    donor.id,
                    now=now,
                    request_id=plan.request_id,
                    reason="memory_preemption",
                    pause_budget_seconds=donor.pause_budget_seconds,
                    pause_deadline=donor.pause_deadline,
                )

            checkpoint_id = self._next_id("ckpt")
            checkpoint = Checkpoint(
                id=checkpoint_id,
                task_id=donor.id,
                allocation_ids=tuple(transfer.allocation_ids),
                bytes=transfer.checkpoint_bytes,
                created_at=now,
            )
            self._checkpoints[checkpoint_id] = checkpoint
            donor.checkpoint_ids.append(checkpoint_id)

            for allocation_id in transfer.allocation_ids:
                allocation = self._allocations[allocation_id]
                if allocation.status is not AllocationStatus.ACTIVE:
                    raise InvariantViolation(
                        f"cannot checkpoint {allocation_id} in status {allocation.status}"
                    )
                self._allocations[allocation_id] = replace(
                    allocation,
                    status=AllocationStatus.CHECKPOINTED,
                    checkpoint_id=checkpoint_id,
                )
                self._active_bytes[donor.id] -= allocation.bytes
                self._active_ids[donor.id].remove(allocation_id)

            checkpoint_total += transfer.checkpoint_bytes
            preempted_tasks.append(donor.id)
            self._emit(
                "checkpoint_created",
                donor.id,
                now=now,
                checkpoint_id=checkpoint_id,
                request_id=plan.request_id,
                bytes=transfer.checkpoint_bytes,
                allocation_count=len(transfer.allocation_ids),
            )

        requester.generation += 1
        requester.updated_at = now
        max_checkpoint_per_donor = max(
            (transfer.checkpoint_bytes for transfer in plan.transfers),
            default=0,
        )
        convergence_seconds = self.timing.estimate(
            plan.rounds, max_checkpoint_per_donor
        )
        self._emit(
            "quota_committed",
            requester.id,
            now=now,
            request_id=plan.request_id,
            old_limit_bytes=old_limit,
            new_limit_bytes=requester.limit_bytes,
            target_limit_bytes=plan.target_limit_bytes,
            transfer_bytes=transfer_total,
            checkpoint_bytes=checkpoint_total,
            preempted_tasks=tuple(preempted_tasks),
            convergence_seconds=convergence_seconds,
        )

        return NegotiationResult(
            request_id=plan.request_id,
            task_id=requester.id,
            status=NegotiationStatus.COMMITTED,
            old_limit_bytes=old_limit,
            new_limit_bytes=requester.limit_bytes,
            target_limit_bytes=plan.target_limit_bytes,
            convergence_seconds=convergence_seconds,
            free_grant_bytes=plan.free_grant_bytes,
            transfer_bytes=transfer_total,
            checkpoint_bytes=checkpoint_total,
            preempted_tasks=tuple(preempted_tasks),
            rounds=plan.rounds,
        )

    def pause_task(
        self, task_id: str, *, reason: str = "manual", now: float | None = None
    ) -> Task:
        timestamp = self._now(now)
        with self._lock:
            task = self._require_task(task_id)
            if task.state is TaskState.PAUSED:
                return replace(task)
            task.state = TaskState.PAUSED
            task.paused_at = timestamp
            task.pause_deadline = timestamp + task.pause_budget_seconds
            task.pause_count += 1
            self._emit(
                "task_paused",
                task_id,
                now=timestamp,
                reason=reason,
                pause_budget_seconds=task.pause_budget_seconds,
                pause_deadline=task.pause_deadline,
            )
            return replace(task)

    def resume_task(
        self, task_id: str, *, now: float | None = None, reason: str = "manual_resume"
    ) -> float:
        timestamp = self._now(now)
        with self._lock:
            task = self._require_task(task_id)
            if task.state is not TaskState.PAUSED:
                return 0.0
            started_at = task.paused_at if task.paused_at is not None else timestamp
            duration = max(0.0, timestamp - started_at)
            task.total_paused_seconds += duration
            task.max_pause_seconds = max(task.max_pause_seconds, duration)
            task.state = TaskState.ACTIVE
            task.paused_at = None
            task.pause_deadline = None
            self._emit("task_resumed", task_id, now=timestamp, reason=reason, duration=duration)
            return duration

    def reap_pauses(self, now: float | None = None) -> tuple[str, ...]:
        """Resume paused tasks at their 30-second maximum budget."""
        timestamp = self._now(now)
        resumed: list[str] = []
        with self._lock:
            for task in list(self._tasks.values()):
                if task.state is not TaskState.PAUSED:
                    continue
                if task.pause_deadline is None or timestamp < task.pause_deadline:
                    continue
                started_at = task.paused_at if task.paused_at is not None else timestamp
                duration = max(0.0, task.pause_deadline - started_at)
                task.total_paused_seconds += duration
                task.max_pause_seconds = max(task.max_pause_seconds, duration)
                task.state = TaskState.ACTIVE
                task.paused_at = None
                task.pause_deadline = None
                resumed.append(task.id)
                self._emit(
                    "pause_budget_reached",
                    task.id,
                    now=task.pause_deadline,
                    duration=duration,
                )
        return tuple(resumed)

    def restore_checkpoint(
        self,
        checkpoint_id: str,
        request_id: str | None = None,
        *,
        now: float | None = None,
    ) -> RestoreResult:
        """Restore a checkpointed task's memory leases after resumption."""
        timestamp = self._now(now)
        with self._lock:
            checkpoint = self._checkpoints.get(checkpoint_id)
            if checkpoint is None:
                raise InvalidMemoryRequest(f"unknown checkpoint: {checkpoint_id}")
            task = self._require_task(checkpoint.task_id)
            if checkpoint.restored_at is not None:
                return RestoreResult(
                    checkpoint_id=checkpoint.id,
                    task_id=task.id,
                    restored_bytes=checkpoint.bytes,
                    allocation_ids=checkpoint.allocation_ids,
                )

            required_target = self._active_bytes_for(task.id) + checkpoint.bytes
            negotiation = None
            if required_target > task.limit_bytes:
                if required_target > task.max_limit_bytes:
                    raise QuotaRejected(
                        "checkpoint restore exceeds task maximum",
                        reason="restore_beyond_max",
                        retryable=False,
                    )
                negotiation = self._commit_increase_locked(
                    task,
                    required_target,
                    request_id or f"restore-{checkpoint.id}",
                    reason="restore_checkpoint",
                    now=timestamp,
                )
                if negotiation.status is not NegotiationStatus.COMMITTED:
                    raise QuotaRejected(
                        negotiation.reason or "checkpoint restore negotiation failed",
                        reason=negotiation.reason or "restore_capacity",
                        retryable=True,
                    )

            restored_ids: list[str] = []
            for old_allocation_id in checkpoint.allocation_ids:
                old_allocation = self._allocations[old_allocation_id]
                if (
                    old_allocation.status is not AllocationStatus.CHECKPOINTED
                    or old_allocation.checkpoint_id != checkpoint.id
                ):
                    raise InvariantViolation(
                        f"checkpoint {checkpoint.id} contains invalid allocation "
                        f"{old_allocation_id}"
                    )
                new_id = self._next_id("rest")
                self._id_seq += 1
                restored = Allocation(
                    id=new_id,
                    task_id=task.id,
                    bytes=old_allocation.bytes,
                    status=AllocationStatus.ACTIVE,
                    created_seq=self._id_seq,
                    restored_from=old_allocation.id,
                )
                self._allocations[new_id] = restored
                self._active_bytes[task.id] += restored.bytes
                self._active_ids.setdefault(task.id, set()).add(new_id)
                self._allocations[old_allocation_id] = replace(
                    old_allocation, status=AllocationStatus.RESTORED
                )
                restored_ids.append(new_id)

            self._checkpoints[checkpoint_id] = replace(
                checkpoint, restored_at=timestamp
            )
            self._emit(
                "checkpoint_restored",
                task.id,
                now=timestamp,
                checkpoint_id=checkpoint_id,
                bytes=checkpoint.bytes,
                allocation_count=len(restored_ids),
            )
            return RestoreResult(
                checkpoint_id=checkpoint.id,
                task_id=task.id,
                restored_bytes=checkpoint.bytes,
                allocation_ids=tuple(restored_ids),
                negotiation=negotiation,
            )


@dataclass
class _Transfer:
    donor_id: str
    amount: int
    kind: str
    allocation_ids: list[str]
    checkpoint_bytes: int


@dataclass
class _QuotaPlan:
    request_id: str
    task_id: str
    old_limit_bytes: int
    target_limit_bytes: int
    free_grant_bytes: int
    transfers: list[_Transfer]
    feasible: bool = True
    reason: str | None = None
    rounds: int = 1
