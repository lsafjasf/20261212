"""500-cycle generational freeze acceptance campaign.

Run directly:

    python -m benchmarks.freeze_stress --cycles 500

The benchmark exercises one exiting tenant and one healthy tenant at the same
time. It fails the process if any acceptance target is missed.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from dataclasses import asdict, dataclass

from callback_registry import (
    CallbackRegistry,
    FrozenTenantError,
    Priority,
    StaleGenerationError,
    TenantConfig,
    TenantState,
)


@dataclass(frozen=True, slots=True)
class StressResult:
    cycles: int
    rejected_during_freeze: int
    accepted: int
    delivered: int
    failed: int
    delivery_rate: float
    cross_generation_callbacks: int
    max_freeze_ms: float
    max_seal_ms: float
    max_drain_ms: float
    max_resume_ms: float
    max_state_convergence_ms: float
    healthy_p99_ms: float
    low_priority_max_delay_ms: float
    failures: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return not self.failures

    def as_dict(self) -> dict[str, object]:
        data = asdict(self)
        data["failures"] = list(self.failures)
        data["passed"] = self.passed
        return data


def _check(
    failures: list[str], condition: bool, message: str
) -> None:
    if not condition:
        failures.append(message)


async def run_stress(
    *,
    cycles: int = 500,
    exiting_callback_delay: float = 0.0005,
    healthy_callback_delay: float = 0.0002,
    healthy_submit_interval: float = 0.001,
    state_convergence_limit_ms: float = 6_000.0,
    healthy_p99_limit_ms: float = 140.0,
    low_priority_limit_ms: float = 12_000.0,
) -> StressResult:
    if cycles < 1:
        raise ValueError("cycles must be positive")

    registry = CallbackRegistry(
        TenantConfig(
            max_pending=50_000,
            freeze_timeout=12.0,
            resume_timeout=6.0,
            low_priority_max_delay=12.0,
            low_priority_promotion_margin=0.25,
        )
    )
    failures: list[str] = []
    exiting_generations: list[int] = []
    low_priority_latencies: list[float] = []
    healthy_submissions = 0
    rejected_during_freeze = 0
    max_freeze_ms = 0.0
    max_seal_ms = 0.0
    max_drain_ms = 0.0
    max_resume_ms = 0.0
    stop_healthy = asyncio.Event()

    async def exiting_callback(notification) -> None:
        await asyncio.sleep(exiting_callback_delay)
        exiting_generations.append(notification.generation)
        if notification.priority is Priority.LOW:
            low_priority_latencies.append(notification.age_ms())

    async def healthy_callback(notification) -> None:
        await asyncio.sleep(healthy_callback_delay)

    async def healthy_producer(lease) -> None:
        nonlocal healthy_submissions
        while not stop_healthy.is_set():
            priority = (
                Priority.HIGH if healthy_submissions % 2 == 0 else Priority.NORMAL
            )
            await registry.submit(lease, healthy_submissions, priority)
            healthy_submissions += 1
            try:
                await asyncio.wait_for(
                    stop_healthy.wait(), timeout=healthy_submit_interval
                )
            except TimeoutError:
                pass

    exiting = await registry.create_tenant("exiting", exiting_callback)
    healthy = await registry.create_tenant("healthy", healthy_callback)
    producer = asyncio.create_task(healthy_producer(healthy))

    try:
        await asyncio.sleep(0.02)
        for cycle in range(cycles):
            expected_generation = exiting.generation
            receipts = []
            if cycle % 2 == 0:
                receipts.append(
                    await registry.submit(exiting, f"low-{cycle}", Priority.LOW)
                )
            for offset in range(4):
                priority = (
                    Priority.HIGH if offset % 2 == 0 else Priority.NORMAL
                )
                receipts.append(
                    await registry.submit(
                        exiting, f"{cycle}-{offset}", priority
                    )
                )

            freeze_task = asyncio.create_task(registry.freeze(exiting))
            for _ in range(20):
                if (await registry.snapshot(exiting)).state is not TenantState.ACTIVE:
                    break
                await asyncio.sleep(0)
            try:
                await registry.submit(exiting, "sealed", Priority.HIGH)
            except (FrozenTenantError, StaleGenerationError):
                rejected_during_freeze += 1
            freeze_report = await freeze_task
            await asyncio.gather(*(receipt.wait(1.0) for receipt in receipts))

            max_freeze_ms = max(max_freeze_ms, freeze_report.duration_ms)
            max_seal_ms = max(max_seal_ms, freeze_report.seal_ms)
            max_drain_ms = max(max_drain_ms, freeze_report.drain_ms)
            _check(
                failures,
                freeze_report.generation == expected_generation,
                f"cycle {cycle}: freeze generation mismatch",
            )
            cycle_generations = exiting_generations[-len(receipts) :]
            _check(
                failures,
                all(
                    generation == expected_generation
                    for generation in cycle_generations
                ),
                f"cycle {cycle}: cross-generation delivery observed",
            )

            resume_report = await registry.resume(exiting, exiting_callback)
            existing_generation = resume_report.generation
            exiting = resume_report.lease
            max_resume_ms = max(max_resume_ms, resume_report.duration_ms)
            _check(
                failures,
                existing_generation == expected_generation + 1,
                f"cycle {cycle}: generation did not advance by one",
            )
            _check(
                failures,
                resume_report.duration_ms <= state_convergence_limit_ms,
                f"cycle {cycle}: resume exceeded convergence limit",
            )
    finally:
        stop_healthy.set()
        with contextlib.suppress(Exception):
            await producer
        with contextlib.suppress(Exception):
            await registry.freeze(healthy, timeout=12.0)
        with contextlib.suppress(Exception):
            await registry.close(timeout=12.0)

    metrics = registry.metrics
    state_convergence_ms = max(max_seal_ms, max_resume_ms)
    healthy_p99_ms = metrics.latency_p99_ms(
        tenant_id="healthy", priorities=[Priority.HIGH, Priority.NORMAL]
    )
    low_priority_max_delay_ms = max(low_priority_latencies, default=0.0)
    delivery_rate = metrics.delivery_rate

    _check(
        failures,
        metrics.cross_generation_callbacks == 0,
        "cross-generation callback counter is non-zero",
    )
    _check(
        failures,
        metrics.accepted == metrics.delivered and metrics.failed == 0,
        "accepted notifications were not all delivered",
    )
    _check(
        failures,
        delivery_rate == 1.0,
        f"delivery rate is {delivery_rate:.6f}",
    )
    _check(
        failures,
        state_convergence_ms <= state_convergence_limit_ms,
        f"state convergence {state_convergence_ms:.3f}ms exceeds "
        f"{state_convergence_limit_ms:.3f}ms",
    )
    _check(
        failures,
        max_freeze_ms <= low_priority_limit_ms + state_convergence_limit_ms,
        f"freeze drain {max_freeze_ms:.3f}ms exceeded the low-priority budget",
    )
    _check(
        failures,
        low_priority_max_delay_ms <= low_priority_limit_ms,
        f"low-priority delay {low_priority_max_delay_ms:.3f}ms exceeds "
        f"{low_priority_limit_ms:.3f}ms",
    )
    _check(
        failures,
        healthy_p99_ms <= healthy_p99_limit_ms,
        f"healthy p99 {healthy_p99_ms:.3f}ms exceeds "
        f"{healthy_p99_limit_ms:.3f}ms",
    )
    _check(
        failures,
        rejected_during_freeze == cycles,
        f"only {rejected_during_freeze}/{cycles} freeze windows rejected new work",
    )

    return StressResult(
        cycles=cycles,
        rejected_during_freeze=rejected_during_freeze,
        accepted=metrics.accepted,
        delivered=metrics.delivered,
        failed=metrics.failed,
        delivery_rate=delivery_rate,
        cross_generation_callbacks=metrics.cross_generation_callbacks,
        max_freeze_ms=max_freeze_ms,
        max_seal_ms=max_seal_ms,
        max_drain_ms=max_drain_ms,
        max_resume_ms=max_resume_ms,
        max_state_convergence_ms=state_convergence_ms,
        healthy_p99_ms=healthy_p99_ms,
        low_priority_max_delay_ms=low_priority_max_delay_ms,
        failures=tuple(failures),
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycles", type=int, default=500)
    args = parser.parse_args()
    result = asyncio.run(run_stress(cycles=args.cycles))
    print(json.dumps(result.as_dict(), indent=2, ensure_ascii=False))
    return 0 if result.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
