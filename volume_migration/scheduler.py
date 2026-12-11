"""Deterministic bounded-worker job scheduler for capacity calculations."""

from __future__ import annotations

import heapq
from dataclasses import dataclass
from collections.abc import Sequence


@dataclass(frozen=True, slots=True)
class ScheduledJob:
    job_id: str
    duration_ms: int


@dataclass(frozen=True, slots=True)
class ScheduleResult:
    makespan_ms: int
    start_ms: dict[str, int]
    finish_ms: dict[str, int]
    total_work_ms: int
    worker_count: int
    utilization: float
    worst_case_bound_ms: int


def schedule_jobs(
    jobs: Sequence[ScheduledJob],
    worker_count: int,
) -> ScheduleResult:
    """Schedule independent jobs on identical workers using a completion heap."""

    if worker_count <= 0:
        raise ValueError("worker_count must be positive")
    if not jobs:
        raise ValueError("jobs must not be empty")

    pending = list(jobs)
    active: list[tuple[int, int, str]] = []
    start_ms: dict[str, int] = {}
    finish_ms: dict[str, int] = {}
    next_serial = 0
    current_time = 0

    def start(job: ScheduledJob, at_ms: int) -> None:
        nonlocal next_serial
        start_ms[job.job_id] = at_ms
        heapq.heappush(
            active,
            (at_ms + job.duration_ms, next_serial, job.job_id),
        )
        next_serial += 1

    while pending and len(active) < worker_count:
        start(pending.pop(0), current_time)

    while active:
        finish_time, _, job_id = heapq.heappop(active)
        finish_ms[job_id] = finish_time
        current_time = finish_time
        while pending and len(active) < worker_count:
            start(pending.pop(0), current_time)

    total_work = sum(job.duration_ms for job in jobs)
    makespan = max(finish_ms.values())
    utilization = total_work / (worker_count * makespan)
    max_duration = max(job.duration_ms for job in jobs)
    waves = (len(jobs) + worker_count - 1) // worker_count
    worst_bound = waves * max_duration
    return ScheduleResult(
        makespan_ms=makespan,
        start_ms=start_ms,
        finish_ms=finish_ms,
        total_work_ms=total_work,
        worker_count=worker_count,
        utilization=utilization,
        worst_case_bound_ms=worst_bound,
    )
