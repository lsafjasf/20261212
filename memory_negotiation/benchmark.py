"""Deterministic acceptance workloads and SLO measurements.

The acceptance battery exercises the real coordinator kernel.  The only modeled
parts are conservative protocol/checkpoint timing estimates; all quota
transactions, accounting, pause deadlines and concurrency guards are real
code paths.
"""

from __future__ import annotations

import random
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any

from .coordinator import MemoryCoordinator
from .errors import QuotaRejected
from .clock import VirtualClock
from .models import GiB, MiB, NegotiationTiming, Priority

SLO_REJECTION_RATE = 0.001
SLO_CONVERGENCE_SECONDS = 5.0
SLO_PAUSE_SECONDS = 30.0


@dataclass(frozen=True)
class WorkloadSpec:
    task_id: str
    priority: Priority
    initial_mib: int
    max_mib: int
    baseline_mib: int
    weight: int


@dataclass(frozen=True)
class BenchmarkConfig:
    requests: int = 100_000
    seed: int = 4007
    profile: str = "full"
    impossible_rate: float = 0.0004
    recycle_every: int = 25
    recycle_batch: int = 48
    concurrency_threads: int = 16
    concurrency_iterations: int = 250


def _spec(
    task_id: str,
    priority: Priority,
    initial_mib: int,
    max_mib: int,
    baseline_mib: int,
    weight: int,
) -> WorkloadSpec:
    return WorkloadSpec(
        task_id=task_id,
        priority=priority,
        initial_mib=initial_mib,
        max_mib=max_mib,
        baseline_mib=baseline_mib,
        weight=weight,
    )


def build_workload_specs(profile: str = "full") -> list[WorkloadSpec]:
    if profile == "smoke":
        specs: list[WorkloadSpec] = []
        for index in range(2):
            specs.append(_spec(f"high-{index}", Priority.HIGH, 128, 512, 64, 8))
        for index in range(4):
            specs.append(_spec(f"normal-{index}", Priority.NORMAL, 96, 256, 32, 4))
        for index in range(6):
            specs.append(_spec(f"low-{index}", Priority.LOW, 64, 256, 16, 2))
        return specs

    if profile != "full":
        raise ValueError(f"unknown workload profile: {profile}")

    specs = []
    for index in range(8):
        specs.append(_spec(f"high-{index:02d}", Priority.HIGH, 768, 4096, 256, 8))
    for index in range(16):
        specs.append(_spec(f"normal-{index:02d}", Priority.NORMAL, 384, 2048, 128, 4))
    for index in range(40):
        specs.append(_spec(f"low-{index:02d}", Priority.LOW, 102, 1024, 32, 2))
    return specs


def hard_capacity_for(specs: list[WorkloadSpec]) -> int:
    initial_total_mib = sum(spec.initial_mib for spec in specs)
    return max(initial_total_mib + 16, 1024) * MiB


@dataclass
class _PendingRequest:
    spec: WorkloadSpec
    amount: int
    request_id: str
    attempts: int = 0
    last_reason: str | None = None


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round((percentile / 100.0) * (len(ordered) - 1))))
    return ordered[index]


def run_request_acceptance(config: BenchmarkConfig) -> dict[str, Any]:
    rng = random.Random(config.seed)
    specs = build_workload_specs(config.profile)
    hard_bytes = hard_capacity_for(specs)
    coordinator = MemoryCoordinator(
        hard_bytes,
        timing=NegotiationTiming(
            round_trip_seconds=0.05,
            commit_seconds=0.005,
            checkpoint_bytes_per_second=GiB,
        ),
        record_events=False,
    )

    baseline_ids: list[str] = []
    for spec in specs:
        coordinator.register_task(
            spec.task_id,
            spec.initial_mib * MiB,
            priority=spec.priority,
            max_limit_bytes=spec.max_mib * MiB,
        )
        baseline_id = f"baseline-{spec.task_id}"
        coordinator.allocate(
            spec.task_id, spec.baseline_mib * MiB, request_id=baseline_id
        )
        baseline_ids.append(baseline_id)

    impossible_count = min(
        config.requests, max(1, int(round(config.requests * config.impossible_rate)))
    )
    impossible_indices = set(
        rng.sample(range(config.requests), impossible_count)
    )
    size_classes_mib = [1, 2, 4, 8, 16, 32, 64, 128, 256]
    size_weights = [22, 20, 18, 14, 10, 8, 5, 2, 1]

    granted_ids: deque[str] = deque()
    all_granted_ids: list[str] = []
    pending: list[_PendingRequest] = []
    convergence_samples: list[float] = []
    wall_samples: list[float] = []
    failure_reasons: dict[str, int] = {}
    accepted_valid = 0
    impossible_rejected = 0
    valid_terminal_rejected = 0
    retry_successes = 0
    negotiation_count = 0
    preemptive_negotiations = 0
    preempted_checkpoint_bytes = 0

    def grant_one(pending_request: _PendingRequest) -> bool:
        nonlocal accepted_valid, retry_successes, negotiation_count
        nonlocal preemptive_negotiations, preempted_checkpoint_bytes
        result = coordinator.allocate(
            pending_request.spec.task_id,
            pending_request.amount,
            request_id=pending_request.request_id,
        )
        granted_ids.append(result.allocation_id)
        all_granted_ids.append(result.allocation_id)
        accepted_valid += 1
        if pending_request.attempts > 0:
            retry_successes += 1
        if result.negotiation is not None:
            negotiation_count += 1
            convergence_samples.append(result.negotiation.convergence_seconds)
            wall_samples.append(result.negotiation.wall_seconds)
            if result.negotiation.checkpoint_bytes > 0:
                preemptive_negotiations += 1
                preempted_checkpoint_bytes += result.negotiation.checkpoint_bytes
        return True

    def retry_pending() -> None:
        nonlocal pending, valid_terminal_rejected
        still_pending: list[_PendingRequest] = []
        for item in pending:
            item.attempts += 1
            try:
                grant_one(item)
            except QuotaRejected as exc:
                item.last_reason = exc.reason
                failure_reasons[exc.reason] = failure_reasons.get(exc.reason, 0) + 1
                if exc.retryable:
                    still_pending.append(item)
                else:
                    valid_terminal_rejected += 1
        pending = still_pending

    def recycle_active_leases() -> int:
        released = 0
        examined = 0
        while granted_ids and released < config.recycle_batch and examined < config.recycle_batch * 4:
            allocation_id = granted_ids.popleft()
            examined += 1
            allocation = coordinator.get_allocation(allocation_id)
            if allocation.status.value == "active":
                coordinator.release_allocation(allocation_id)
                released += 1
        return released

    for request_index in range(config.requests):
        if request_index in impossible_indices:
            impossible_task = rng.choice(specs)
            impossible_bytes = hard_bytes + rng.randint(1, 1024) * MiB
            try:
                coordinator.allocate(
                    impossible_task.task_id,
                    impossible_bytes,
                    request_id=f"impossible-{request_index}",
                )
            except QuotaRejected as exc:
                if not exc.retryable and exc.reason in {
                    "beyond_task_max",
                    "unsafe_below_active",
                }:
                    impossible_rejected += 1
                else:
                    valid_terminal_rejected += 1
            continue

        spec = rng.choices(specs, weights=[item.weight for item in specs], k=1)[0]
        size_mib = rng.choices(size_classes_mib, weights=size_weights, k=1)[0]
        item = _PendingRequest(
            spec=spec,
            amount=size_mib * MiB,
            request_id=f"req-{request_index:07d}",
        )
        try:
            grant_one(item)
        except QuotaRejected:
            pending.append(item)

        if request_index % config.recycle_every == 0:
            recycle_active_leases()
            coordinator.reap_pauses(time.monotonic() + SLO_PAUSE_SECONDS + 1.0)
            retry_pending()

    drain_reap_now = time.monotonic() + SLO_PAUSE_SECONDS + 1.0
    coordinator.reap_pauses(drain_reap_now)

    drain_rounds = 0
    for drain_round in range(128):
        drain_rounds += 1
        coordinator.reap_pauses(time.monotonic() + SLO_PAUSE_SECONDS + 1.0)
        for allocation_id in [*baseline_ids, *all_granted_ids]:
            try:
                coordinator.release_allocation(allocation_id)
            except Exception:
                pass
        retry_pending()
        if not pending:
            break

    if pending:
        valid_terminal_rejected += len(pending)
        for item in pending:
            reason = item.last_reason or "drain_timeout"
            failure_reasons[reason] = failure_reasons.get(reason, 0) + 1

    audit_now = time.monotonic() + SLO_PAUSE_SECONDS + 1.0
    coordinator.reap_pauses(audit_now)
    audit = coordinator.audit(audit_now)
    coordinator.verify_invariants(audit_now)

    registered_ids = {task.id for task in coordinator.list_tasks()}
    missing_tasks = [spec.task_id for spec in specs if spec.task_id not in registered_ids]
    unresolved_pending = len(pending)
    total_rejected = impossible_rejected + valid_terminal_rejected
    rejection_rate = total_rejected / config.requests
    max_convergence = max(convergence_samples, default=0.0)
    report = {
        "name": "request_acceptance",
        "profile": config.profile,
        "requests": config.requests,
        "valid_requests": config.requests - impossible_count,
        "impossible_requests": impossible_count,
        "accepted_valid_requests": accepted_valid,
        "retry_successes": retry_successes,
        "negotiated_requests": negotiation_count,
        "preemptive_negotiations": preemptive_negotiations,
        "preempted_checkpoint_bytes": preempted_checkpoint_bytes,
        "impossible_rejections": impossible_rejected,
        "valid_terminal_rejections": valid_terminal_rejected,
        "unresolved_pending": unresolved_pending,
        "drain_rounds": drain_rounds,
        "transient_retry_reasons": failure_reasons,
        "pending_details": [
            {
                "task_id": item.spec.task_id,
                "amount_mib": item.amount // MiB,
                "attempts": item.attempts,
                "last_reason": item.last_reason,
            }
            for item in pending
        ],
        "total_rejected": total_rejected,
        "rejection_rate": rejection_rate,
        "rejection_rate_limit": SLO_REJECTION_RATE,
        "lost_confirmed_tasks": len(missing_tasks),
        "registered_tasks": len(specs),
        "hard_capacity_bytes": hard_bytes,
        "hard_violations": len(audit.violations),
        "audit_violations": list(audit.violations),
        "max_convergence_seconds": max_convergence,
        "p95_convergence_seconds": _percentile(convergence_samples, 95),
        "p99_convergence_seconds": _percentile(convergence_samples, 99),
        "max_wall_negotiation_seconds": max(wall_samples, default=0.0),
        "p95_wall_negotiation_seconds": _percentile(wall_samples, 95),
        "max_pause_seconds": audit.max_pause_seconds,
        "pause_limit_seconds": SLO_PAUSE_SECONDS,
        "total_limit_bytes": audit.total_limit_bytes,
        "total_active_bytes": audit.total_active_bytes,
        "total_checkpoint_bytes": audit.total_checkpoint_bytes,
        "checkpoint_count": audit.checkpoint_count,
    }
    report["passed"] = (
        rejection_rate < SLO_REJECTION_RATE
        and impossible_rejected == impossible_count
        and valid_terminal_rejected == 0
        and unresolved_pending == 0
        and len(missing_tasks) == 0
        and audit.passed
        and max_convergence <= SLO_CONVERGENCE_SECONDS
        and audit.max_pause_seconds <= SLO_PAUSE_SECONDS
    )
    return report


def run_slo_scenarios() -> dict[str, Any]:
    """Exercise the two explicit time bounds with a deterministic clock."""
    timing = NegotiationTiming(
        round_trip_seconds=0.10,
        commit_seconds=0.01,
        checkpoint_bytes_per_second=GiB,
    )

    worst_clock = VirtualClock(0.0)
    worst = MemoryCoordinator(
        8 * GiB, clock=worst_clock.now, timing=timing, record_events=False
    )
    worst.register_task(
        "critical", 4 * GiB, priority=Priority.HIGH, max_limit_bytes=8 * GiB
    )
    worst.register_task(
        "bulk-low", 4 * GiB, priority=Priority.LOW, max_limit_bytes=4 * GiB
    )
    worst.allocate("bulk-low", 4 * GiB, request_id="bulk-full", now=0.0)
    worst_result = worst.request_limit(
        "critical", 8 * GiB, request_id="worst-4gib-checkpoint", now=0.0
    )
    worst_audit = worst.verify_invariants(0.0)

    pause_clock = VirtualClock(1000.0)
    pause = MemoryCoordinator(
        100 * MiB, clock=pause_clock.now, timing=timing, record_events=False
    )
    pause.register_task(
        "burst", 40 * MiB, priority=Priority.HIGH, max_limit_bytes=100 * MiB
    )
    pause.register_task(
        "low-task", 60 * MiB, priority=Priority.LOW, max_limit_bytes=100 * MiB
    )
    for index in range(6):
        pause.allocate(
            "low-task", 10 * MiB, request_id=f"pause-low-{index}", now=1000.0
        )
    burst_result = pause.allocate(
        "burst", 80 * MiB, request_id="pause-burst", now=1000.0
    )
    low_task = pause.get_task("low-task")
    assert low_task.pause_deadline == 1030.0
    assert pause.reap_pauses(1029.999) == ()
    before_deadline_audit = pause.audit(1029.999)
    resumed = pause.reap_pauses(1030.0)
    deadline_audit = pause.audit(1030.0)
    checkpoint_id = low_task.checkpoint_ids[0]
    pause.release_allocation("pause-burst")
    restore = pause.restore_checkpoint(checkpoint_id, now=1031.0)
    restore_audit = pause.verify_invariants(1031.0)

    max_convergence = max(
        worst_result.convergence_seconds,
        burst_result.negotiation.convergence_seconds if burst_result.negotiation else 0.0,
    )
    max_pause = deadline_audit.max_pause_seconds
    violations = list(worst_audit.violations) + list(before_deadline_audit.violations)
    violations += list(deadline_audit.violations) + list(restore_audit.violations)
    passed = (
        worst_result.status.value == "committed"
        and burst_result.status == "granted"
        and resumed == ("low-task",)
        and restore.restored_bytes == 40 * MiB
        and max_convergence <= SLO_CONVERGENCE_SECONDS
        and max_pause <= SLO_PAUSE_SECONDS
        and not violations
    )
    return {
        "name": "deterministic_slo_scenarios",
        "worst_checkpoint_bytes": 4 * GiB,
        "worst_convergence_seconds": worst_result.convergence_seconds,
        "burst_convergence_seconds": (
            burst_result.negotiation.convergence_seconds
            if burst_result.negotiation
            else 0.0
        ),
        "max_convergence_seconds": max_convergence,
        "convergence_limit_seconds": SLO_CONVERGENCE_SECONDS,
        "pause_deadline_seconds": 30.0,
        "max_pause_seconds": max_pause,
        "pause_before_deadline_open_seconds": before_deadline_audit.max_pause_seconds,
        "restored_checkpoint_bytes": restore.restored_bytes,
        "violations": violations,
        "passed": passed,
    }


def run_concurrency_check(config: BenchmarkConfig) -> dict[str, Any]:
    rng = random.Random(config.seed + 101)
    hard_bytes = 32 * GiB
    coordinator = MemoryCoordinator(hard_bytes, record_events=False)

    for index in range(8):
        coordinator.register_task(
            f"high-{index}",
            3 * GiB,
            priority=Priority.HIGH,
            max_limit_bytes=8 * GiB,
        )
    for index in range(8):
        coordinator.register_task(
            f"low-{index}",
            1 * GiB,
            priority=Priority.LOW,
            max_limit_bytes=4 * GiB,
        )

    thread_count = max(2, config.concurrency_threads)
    if thread_count % 2:
        thread_count += 1
    high_worker_count = thread_count // 2
    barrier = threading.Barrier(thread_count)
    errors: list[str] = []
    operation_count = 0
    operation_lock = threading.Lock()

    def worker(index: int, task_id: str) -> None:
        nonlocal operation_count
        barrier.wait()
        try:
            for iteration in range(config.concurrency_iterations):
                amount = rng.randint(1, 64) * MiB
                allocation_id = f"conc-{index}-{iteration}"
                result = coordinator.allocate(
                    task_id, amount, request_id=allocation_id
                )
                coordinator.release_allocation(result.allocation_id)
                with operation_lock:
                    operation_count += 1
                if iteration % 50 == 0:
                    coordinator.verify_invariants()
        except Exception as exc:  # noqa: BLE001 - stress report captures all
            errors.append(f"{task_id}: {type(exc).__name__}: {exc}")

    def negotiator() -> None:
        targets_mib = [4096, 5120, 6144, 7168, 8192]
        try:
            for iteration in range(200):
                task_id = f"high-{iteration % 8}"
                target = targets_mib[iteration % len(targets_mib)] * MiB
                coordinator.request_limit(
                    task_id, target, request_id=f"conc-negot-{iteration}", enqueue=False
                )
                if iteration % 25 == 0:
                    coordinator.verify_invariants()
        except Exception as exc:  # noqa: BLE001 - stress report captures all
            errors.append(f"negotiator: {type(exc).__name__}: {exc}")

    threads = []
    for index in range(thread_count):
        if index < high_worker_count:
            task_id = f"high-{index % 8}"
            name = f"high-worker-{index}"
        else:
            task_id = f"low-{index % 8}"
            name = f"low-worker-{index}"
        threads.append(
            threading.Thread(target=worker, args=(index, task_id), name=name)
        )
    negotiator_thread = threading.Thread(target=negotiator, name="quota-negotiator")

    started = time.perf_counter()
    for thread in threads:
        thread.start()
    negotiator_thread.start()
    for thread in threads:
        thread.join()
    negotiator_thread.join()
    elapsed = time.perf_counter() - started

    coordinator.reap_pauses(time.monotonic() + SLO_PAUSE_SECONDS + 1.0)
    audit = coordinator.audit(time.monotonic() + SLO_PAUSE_SECONDS + 1.0)
    if not audit.passed:
        errors.extend(audit.violations)

    return {
        "name": "real_thread_concurrency",
        "worker_threads": thread_count,
        "negotiator_threads": 1,
        "operations": operation_count,
        "negotiation_iterations": 200,
        "elapsed_seconds": elapsed,
        "error_count": len(errors),
        "errors": errors[:20],
        "hard_violations": len(audit.violations),
        "max_pause_seconds": audit.max_pause_seconds,
        "passed": not errors and audit.passed and audit.max_pause_seconds <= SLO_PAUSE_SECONDS,
    }


def run_benchmark(config: BenchmarkConfig | None = None) -> dict[str, Any]:
    config = config or BenchmarkConfig()
    acceptance = run_request_acceptance(config)
    scenarios = run_slo_scenarios()
    concurrency = run_concurrency_check(config)
    passed = bool(
        acceptance["passed"] and scenarios["passed"] and concurrency["passed"]
    )
    return {
        "tool": "dynamic-memory-negotiation",
        "schema_version": 1,
        "generated_at_unix": time.time(),
        "slo_thresholds": {
            "rejection_rate_lt": SLO_REJECTION_RATE,
            "confirmed_task_loss": 0,
            "convergence_seconds_lte": SLO_CONVERGENCE_SECONDS,
            "low_priority_pause_seconds_lte": SLO_PAUSE_SECONDS,
            "hard_cap_violations": 0,
        },
        "acceptance": acceptance,
        "scenarios": scenarios,
        "concurrency": concurrency,
        "passed": passed,
    }
