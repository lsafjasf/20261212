from __future__ import annotations

import json
import random
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from .metrics import percentile, summarize_ms
from .model import HandoffMode, Priority, TaskState
from .scheduler import HandoffScheduler, WorkerPool
from .simulation import LowPriorityDeadlineSimulation

SOURCE_DOMAIN = "old-a"
TARGET_DOMAIN = "new-b"


@dataclass(frozen=True)
class BenchmarkConfig:
    tasks: int = 6000
    workers_per_domain: int = 4
    initial_backlog: int = 2000
    stream_tasks: int = 2000
    contraction_backlog: int = 2000
    churn_iterations: int = 10
    handoff_interval_seconds: float = 0.02
    seed: int = 40018
    handoff_budget_s: float = 5.0
    p99_budget_ms: float = 150.0
    terminal_timeout_s: float = 10.0

    def __post_init__(self) -> None:
        phase_total = (
            self.initial_backlog + self.stream_tasks + self.contraction_backlog
        )
        if phase_total != self.tasks:
            raise ValueError(
                f"phase counts sum to {phase_total}, expected tasks={self.tasks}"
            )
        if self.churn_iterations < 1:
            raise ValueError("churn_iterations must be positive")


class ExecutionJournal:
    """Thread-safe side-effect ledger used to detect duplicate execution."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counts: dict[str, int] = {}
        self.order: list[str] = []

    def record(self, task: Any) -> None:
        with self._lock:
            self.counts[task.task_id] = self.counts.get(task.task_id, 0) + 1
            self.order.append(task.task_id)

    def duplicate_ids(self) -> dict[str, int]:
        with self._lock:
            return {
                task_id: count
                for task_id, count in self.counts.items()
                if count > 1
            }

    @property
    def total_executions(self) -> int:
        with self._lock:
            return sum(self.counts.values())


def choose_priority(rng: random.Random) -> Priority:
    return rng.choices(
        [Priority.HIGH, Priority.NORMAL, Priority.LOW],
        weights=[2, 5, 3],
        k=1,
    )[0]


def run_benchmark(config: BenchmarkConfig | None = None) -> dict[str, Any]:
    cfg = config or BenchmarkConfig()
    started_wall = time.perf_counter()
    rng = random.Random(cfg.seed)
    priorities = [choose_priority(rng) for _ in range(cfg.tasks)]

    scheduler = HandoffScheduler(low_aging_seconds=10.0)
    journal = ExecutionJournal()
    scheduler.add_domain(SOURCE_DOMAIN)
    scheduler.add_domain(TARGET_DOMAIN)

    pool_source = WorkerPool(
        scheduler, SOURCE_DOMAIN, cfg.workers_per_domain, journal.record
    )
    pool_target = WorkerPool(
        scheduler, TARGET_DOMAIN, cfg.workers_per_domain, journal.record
    )
    pool_source.start()
    pool_target.start()

    reports = []
    errors: list[str] = []
    task_id = lambda index: f"task-{index:05d}"

    try:
        for index in range(cfg.initial_backlog):
            scheduler.submit(
                task_id(index),
                priority=priorities[index],
                domain=SOURCE_DOMAIN,
                phase="initial",
            )

        scale_out = scheduler.handoff(
            SOURCE_DOMAIN,
            TARGET_DOMAIN,
            mode=HandoffMode.SCALE_OUT,
            handoff_id=f"handoff-scale-out-{cfg.seed}",
        )
        reports.append(scale_out)

        stream_start = cfg.initial_backlog
        batch_size = cfg.stream_tasks // cfg.churn_iterations
        for iteration in range(cfg.churn_iterations):
            time.sleep(cfg.handoff_interval_seconds)
            if iteration == cfg.churn_iterations - 1:
                batch_count = (
                    cfg.stream_tasks - batch_size * (cfg.churn_iterations - 1)
                )
            else:
                batch_count = batch_size

            if iteration % 2 == 0:
                source, target = SOURCE_DOMAIN, TARGET_DOMAIN
            else:
                source, target = TARGET_DOMAIN, SOURCE_DOMAIN

            for offset in range(batch_count):
                index = stream_start + iteration * batch_size + offset
                scheduler.submit(
                    task_id(index),
                    priority=priorities[index],
                    domain=source,
                    phase="stream",
                )

            report = scheduler.handoff(
                source,
                target,
                mode=HandoffMode.CHURN,
                handoff_id=f"handoff-churn-{cfg.seed}-{iteration:02d}",
            )
            reports.append(report)

        contraction_start = cfg.initial_backlog + cfg.stream_tasks
        for offset in range(cfg.contraction_backlog):
            index = contraction_start + offset
            scheduler.submit(
                task_id(index),
                priority=priorities[index],
                domain=SOURCE_DOMAIN,
                phase="contract",
            )

        scale_in = scheduler.handoff(
            SOURCE_DOMAIN,
            TARGET_DOMAIN,
            mode=HandoffMode.DRAIN,
            handoff_id=f"handoff-scale-in-{cfg.seed}",
        )
        reports.append(scale_in)

        if not scheduler.wait_until_complete(cfg.terminal_timeout_s):
            unfinished = [
                task.task_id
                for task in scheduler._tasks.values()
                if task.state is not TaskState.COMPLETED
            ][:20]
            errors.append(f"terminal wait timed out; unfinished={unfinished}")
    finally:
        if not pool_source.stop(timeout=2.0):
            errors.append("source worker pool did not stop cleanly")
        if not pool_target.stop(timeout=2.0):
            errors.append("target worker pool did not stop cleanly")
        errors.extend(pool_source.errors)
        errors.extend(pool_target.errors)

    wall_seconds = time.perf_counter() - started_wall
    return _build_report(
        cfg=cfg,
        scheduler=scheduler,
        journal=journal,
        reports=reports,
        errors=errors,
        wall_seconds=wall_seconds,
        simulation=LowPriorityDeadlineSimulation().run(),
    )


def _build_report(
    *,
    cfg: BenchmarkConfig,
    scheduler: HandoffScheduler,
    journal: ExecutionJournal,
    reports: list[Any],
    errors: list[str],
    wall_seconds: float,
    simulation: dict[str, Any],
) -> dict[str, Any]:
    task_ids = [f"task-{index:05d}" for index in range(cfg.tasks)]
    tasks = [scheduler.get_task(task_id) for task_id in task_ids]
    dispatch_ms = [
        (task.claimed_at - task.enqueued_at) * 1000.0
        for task in tasks
        if task.claimed_at is not None
    ]
    completion_ms = [
        (task.completed_at - task.enqueued_at) * 1000.0
        for task in tasks
        if task.completed_at is not None
    ]
    low_dispatch_ms = [
        (task.claimed_at - task.enqueued_at) * 1000.0
        for task in tasks
        if task.priority is Priority.LOW and task.claimed_at is not None
    ]
    phase_latency: dict[str, dict[str, float | int]] = {}
    for phase in ("initial", "stream", "contract"):
        samples = [
            (task.claimed_at - task.enqueued_at) * 1000.0
            for task in tasks
            if task.phase == phase and task.claimed_at is not None
        ]
        phase_latency[phase] = summarize_ms(samples)

    durations_s = [report.duration_s for report in reports]
    handoff_p99_ms = percentile([duration * 1000.0 for duration in durations_s], 0.99)
    duplicate_ids = journal.duplicate_ids()
    state_counts: dict[str, int] = {}
    for task in tasks:
        state_counts[task.state.value] = state_counts.get(task.state.value, 0) + 1

    dispatch_stats = summarize_ms(dispatch_ms)
    completion_stats = summarize_ms(completion_ms)
    low_stats = summarize_ms(low_dispatch_ms)
    scale_out = next(report for report in reports if report.mode == HandoffMode.SCALE_OUT.value)
    scale_in = [report for report in reports if report.mode == HandoffMode.DRAIN.value]
    churn = [report for report in reports if report.mode == HandoffMode.CHURN.value]

    checks = {
        "all_tasks_reached_terminal": all(
            task.state is TaskState.COMPLETED for task in tasks
        ),
        "zero_task_loss": (
            len(tasks) == cfg.tasks
            and set(journal.counts) == set(task_ids)
            and state_counts.get("completed", 0) == cfg.tasks
        ),
        "zero_duplicate_execution": (
            not duplicate_ids and journal.total_executions == cfg.tasks
        ),
        "handoff_within_5_seconds": all(
            duration <= cfg.handoff_budget_s for duration in durations_s
        ),
        "dispatch_p99_within_150_ms": float(dispatch_stats["p99_ms"]) <= cfg.p99_budget_ms,
        "completion_p99_within_150_ms": float(completion_stats["p99_ms"]) <= cfg.p99_budget_ms,
        "observed_low_wait_within_10_seconds": float(low_stats["max_ms"]) <= 10_000.0,
        "deterministic_low_deadline_passed": bool(simulation["within_deadline"]),
        "no_handoff_errors": not errors,
    }

    return {
        "uid": "4-0018",
        "scenario": "two-domain handoff scale-out/churn/scale-in",
        "parameters": asdict(cfg),
        "wall_seconds": round(wall_seconds, 6),
        "throughput_tasks_per_second": round(cfg.tasks / wall_seconds, 1),
        "execution": {
            "submitted": cfg.tasks,
            "unique_executed": len(journal.counts),
            "total_executions": journal.total_executions,
            "duplicate_task_ids": duplicate_ids,
            "registry_counts": state_counts,
        },
        "handoff": {
            "count": len(reports),
            "max_duration_s": max(durations_s, default=0.0),
            "p99_duration_ms": round(handoff_p99_ms, 4),
            "budget_s": cfg.handoff_budget_s,
            "scale_out": scale_out.to_dict(),
            "scale_in": [report.to_dict() for report in scale_in],
            "churn_reports": [report.to_dict() for report in churn],
            "errors": errors,
        },
        "latency_ms": {
            "dispatch_enqueue_to_claim": dispatch_stats,
            "completion_enqueue_to_complete": completion_stats,
            "low_priority_dispatch": low_stats,
            "by_submission_phase": phase_latency,
            "budget_p99_ms": cfg.p99_budget_ms,
        },
        "low_priority_deadline_simulation": simulation,
        "checks": checks,
        "passed": all(checks.values()),
    }


def write_report(report: dict[str, Any], output_path: str | Path) -> Path:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return path
