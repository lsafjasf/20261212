from __future__ import annotations

import math
import random
from collections import deque
from dataclasses import dataclass, field
from typing import Literal

from .config import PriorityConfig
from .policy import AdaptivePriorityController


@dataclass(frozen=True, slots=True)
class LoadPhase:
    start_s: float
    end_s: float
    foreground_rate: float


@dataclass(frozen=True, slots=True)
class Workload:
    duration_s: float = 600.0
    foreground_rate: float = 350.0
    initial_index_backlog: int = 0
    index_arrival_rate: float = 0.0
    seed: int = 7
    foreground_service_ms: float = 2.0
    index_batch_items: int = 10
    phases: tuple[LoadPhase, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if self.duration_s <= 0:
            raise ValueError("duration_s must be positive")
        if self.foreground_rate < 0 or self.index_arrival_rate < 0:
            raise ValueError("arrival rates cannot be negative")
        if self.initial_index_backlog < 0:
            raise ValueError("initial_index_backlog cannot be negative")
        if self.foreground_service_ms <= 0:
            raise ValueError("foreground_service_ms must be positive")
        if self.index_batch_items < 1:
            raise ValueError("index_batch_items must be at least 1")
        for phase in self.phases:
            if phase.start_s < 0 or phase.end_s <= phase.start_s:
                raise ValueError("load phases must have a positive interval")
            if phase.foreground_rate < 0:
                raise ValueError("phase rates cannot be negative")

    def foreground_rate_at(self, at_s: float) -> float:
        for phase in self.phases:
            if phase.start_s <= at_s < phase.end_s:
                return phase.foreground_rate
        return self.foreground_rate


@dataclass(frozen=True, slots=True)
class SimulationResult:
    duration_s: float
    write_count: int
    write_p99_slo_ms: float
    write_p99_ms: float
    write_max_ms: float
    p99_breaches: int
    index_baseline_rate: float
    min_index_rate_ratio: float
    index_throughput_per_s: float
    index_ratio_of_baseline: float
    index_rate_floor: float
    backlog_limit: int
    max_index_pause_limit_s: float
    initial_backlog: int
    remaining_backlog: int
    max_backlog: int
    max_index_pause_s: float
    index_rejected: int
    mode_seconds: dict[str, float]
    final_mode: str

    @property
    def p99_ok(self) -> bool:
        return self.write_p99_ms <= self.write_p99_slo_ms

    @property
    def catchup_ok(self) -> bool:
        return self.index_ratio_of_baseline >= self.min_index_rate_ratio

    @property
    def backlog_ok(self) -> bool:
        return self.max_backlog <= self.backlog_limit

    @property
    def pause_ok(self) -> bool:
        return self.max_index_pause_s <= self.max_index_pause_limit_s


@dataclass(slots=True)
class _Task:
    kind: Literal["write", "index"]
    cost_ms: float
    enqueued_s: float
    items: int = 1
    sequence: int = 0
    tag: float = 0.0


_EPSILON = 1e-9


def simulate(
    config: PriorityConfig,
    workload: Workload,
) -> SimulationResult:
    """Run a deterministic dual-queue shared-disk simulation."""

    rng = random.Random(workload.seed)
    controller = AdaptivePriorityController(config)
    foreground: deque[_Task] = deque()
    index_queue: deque[_Task] = deque()
    sequence = 0

    initial_backlog = min(workload.initial_index_backlog, config.backlog_limit)
    index_rejected = workload.initial_index_backlog - initial_backlog
    backlog = initial_backlog
    max_backlog = backlog
    index_done = 0

    latencies: list[float] = []
    max_latency = 0.0
    p99_breaches = 0

    next_write_arrival = _next_arrival(
        0.0,
        workload.foreground_rate_at(0.0),
        workload.duration_s,
        rng,
    )
    next_index_arrival = _next_arrival(
        0.0, workload.index_arrival_rate, workload.duration_s, rng
    )
    next_control = 0.0
    completion_at = math.inf
    completion_task: _Task | None = None

    virtual_time = 0.0
    write_finish = 0.0
    index_finish = 0.0

    mode_seconds: dict[str, float] = {}
    current_mode = "idle"
    current_mode_since = 0.0

    pause_started_s: float | None = 0.0 if backlog > 0 else None
    max_index_pause_s = 0.0
    now = 0.0

    while True:
        next_event = min(
            next_write_arrival,
            next_index_arrival,
            next_control,
            completion_at,
        )
        if math.isinf(next_event):
            break
        now = next_event

        if completion_task is not None and abs(completion_at - now) <= _EPSILON:
            task = completion_task
            completion_task = None
            completion_at = math.inf
            if task.kind == "write":
                latency = max(0.0, (now - task.enqueued_s) * 1_000.0)
                latencies.append(latency)
                max_latency = max(max_latency, latency)
                p99_breaches += int(latency > config.write_p99_slo_ms)
                controller.observe_write(latency, now)
            else:
                index_done += task.items
                backlog = max(0, backlog - task.items)
                if pause_started_s is not None:
                    max_index_pause_s = max(
                        max_index_pause_s, now - pause_started_s
                    )
                pause_started_s = now if backlog > 0 else None

        while next_write_arrival <= now + _EPSILON:
            arrival_s = next_write_arrival
            share = controller.last_decision.index_share
            write_weight = max(_EPSILON, 1.0 - share)
            task = _Task(
                kind="write",
                cost_ms=workload.foreground_service_ms,
                enqueued_s=arrival_s,
                sequence=sequence,
            )
            sequence += 1
            task.tag = max(virtual_time, write_finish) + task.cost_ms / write_weight
            write_finish = task.tag
            foreground.append(task)
            next_write_arrival = _next_arrival(
                arrival_s,
                workload.foreground_rate_at(arrival_s),
                workload.duration_s,
                rng,
            )

        while next_index_arrival <= now + _EPSILON:
            room = config.backlog_limit - backlog
            if room > 0:
                if pause_started_s is None:
                    pause_started_s = next_index_arrival
                backlog += 1
                max_backlog = max(max_backlog, backlog)
            else:
                index_rejected += 1
            next_index_arrival = _next_arrival(
                next_index_arrival,
                workload.index_arrival_rate,
                workload.duration_s,
                rng,
            )

        if now + _EPSILON >= next_control:
            oldest_write_ms = (
                max(0.0, (now - foreground[0].enqueued_s) * 1_000.0)
                if foreground
                else 0.0
            )
            decision = controller.decide(now, backlog, oldest_write_ms)
            if decision.mode != current_mode:
                mode_seconds[current_mode] = (
                    mode_seconds.get(current_mode, 0.0) + now - current_mode_since
                )
                current_mode = decision.mode
                current_mode_since = now
            while next_control <= now + _EPSILON:
                next_control += config.control_interval_s

        if not index_queue and backlog > 0:
            items = min(workload.index_batch_items, backlog)
            task = _Task(
                kind="index",
                cost_ms=items * config.index_item_cost_ms,
                enqueued_s=now,
                items=items,
                sequence=sequence,
            )
            sequence += 1
            index_weight = controller.last_decision.index_share
            if index_weight <= _EPSILON:
                index_weight = 1.0
            task.tag = max(virtual_time, index_finish) + task.cost_ms / index_weight
            index_finish = task.tag
            index_queue.append(task)

        if completion_task is None and (foreground or index_queue):
            share = controller.last_decision.index_share
            choice, virtual_time = _select_task(
                foreground,
                index_queue,
                share,
                virtual_time,
            )
            if choice is not None:
                completion_task = choice
                completion_at = now + choice.cost_ms / 1_000.0

        if (
            now + _EPSILON >= workload.duration_s
            and not foreground
            and (completion_task is None or completion_task.kind == "index")
        ):
            break

    if pause_started_s is not None and backlog > 0:
        max_index_pause_s = max(max_index_pause_s, now - pause_started_s)
    mode_seconds[current_mode] = (
        mode_seconds.get(current_mode, 0.0) + now - current_mode_since
    )

    elapsed_s = max(now, workload.duration_s if now > 0 else _EPSILON)
    return SimulationResult(
        duration_s=elapsed_s,
        write_count=len(latencies),
        write_p99_slo_ms=config.write_p99_slo_ms,
        write_p99_ms=_percentile(latencies, 0.99),
        write_max_ms=max_latency,
        p99_breaches=p99_breaches,
        index_baseline_rate=config.index_baseline_rate,
        min_index_rate_ratio=config.min_index_rate_ratio,
        index_throughput_per_s=index_done / elapsed_s,
        index_ratio_of_baseline=(
            index_done / elapsed_s / config.index_baseline_rate
        ),
        index_rate_floor=config.index_rate_floor,
        backlog_limit=config.backlog_limit,
        max_index_pause_limit_s=config.max_index_pause_s,
        initial_backlog=initial_backlog,
        remaining_backlog=backlog,
        max_backlog=max_backlog,
        max_index_pause_s=max_index_pause_s,
        index_rejected=index_rejected,
        mode_seconds=mode_seconds,
        final_mode=current_mode,
    )


def _select_task(
    foreground: deque[_Task],
    index_queue: deque[_Task],
    index_share: float,
    virtual_time: float,
) -> tuple[_Task | None, float]:
    index_share = min(1.0, max(0.0, index_share))
    write_candidate = foreground[0].tag if foreground else math.inf
    index_eligible = bool(index_queue) and (
        index_share > _EPSILON or not foreground
    )
    index_candidate = index_queue[0].tag if index_eligible else math.inf

    if write_candidate <= index_candidate:
        task = foreground.popleft()
    elif math.isfinite(index_candidate):
        task = index_queue.popleft()
    else:
        task = None
    if task is not None:
        virtual_time = max(virtual_time, task.tag)
    return task, virtual_time


def _next_arrival(
    after_s: float,
    rate: float,
    duration_s: float,
    rng: random.Random,
) -> float:
    if rate <= 0 or after_s >= duration_s:
        return math.inf
    arrival = after_s + rng.expovariate(rate)
    return arrival if arrival < duration_s else math.inf


def _percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, math.ceil(len(ordered) * quantile) - 1)
    return ordered[index]
