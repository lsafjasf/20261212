"""Lock-free-in-practice counters and latency reservoirs for one event loop."""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Iterable

from .models import Priority


def percentile(samples: Iterable[float], quantile: float) -> float:
    """Return a nearest-rank percentile; ``0.99`` means p99."""

    ordered = sorted(samples)
    if not ordered:
        return 0.0
    if not 0.0 < quantile <= 1.0:
        raise ValueError("quantile must be in (0, 1]")
    rank = max(0, math.ceil(quantile * len(ordered)) - 1)
    return ordered[rank]


@dataclass(slots=True)
class RegistryMetrics:
    """Aggregate counters and bounded latency reservoirs.

    The registry runs on one event loop, so plain integer updates are atomic
    with respect to other tasks. Latency reservoirs are bounded to keep memory
    flat during long freeze/resume campaigns.
    """

    accepted: int = 0
    delivered: int = 0
    failed: int = 0
    rejected: int = 0
    stale_rejected: int = 0
    retries: int = 0
    cross_generation_callbacks: int = 0
    latency_samples: deque[tuple[float, str, Priority]] = field(
        default_factory=lambda: deque(maxlen=200_000)
    )
    freeze_seal_ms: deque[float] = field(default_factory=lambda: deque(maxlen=10_000))
    freeze_drain_ms: deque[float] = field(default_factory=lambda: deque(maxlen=10_000))
    resume_ms: deque[float] = field(default_factory=lambda: deque(maxlen=10_000))

    def record_accepted(self) -> None:
        self.accepted += 1

    def record_rejected(self, *, stale: bool = False) -> None:
        self.rejected += 1
        if stale:
            self.stale_rejected += 1

    def record_delivered(
        self, *, tenant_id: str, priority: Priority, latency_ms: float
    ) -> None:
        self.delivered += 1
        self.latency_samples.append((latency_ms, tenant_id, priority))

    def record_failed(self) -> None:
        self.failed += 1

    def record_retry(self) -> None:
        self.retries += 1

    def record_cross_generation_callback(self) -> None:
        self.cross_generation_callbacks += 1

    def record_freeze(self, seal_ms: float, drain_ms: float) -> None:
        self.freeze_seal_ms.append(seal_ms)
        self.freeze_drain_ms.append(drain_ms)

    def record_resume(self, duration_ms: float) -> None:
        self.resume_ms.append(duration_ms)

    @property
    def delivery_rate(self) -> float:
        if self.accepted == 0:
            return 1.0
        return self.delivered / self.accepted

    def latency_p99_ms(
        self,
        *,
        tenant_id: str | None = None,
        priorities: Iterable[Priority] | None = None,
    ) -> float:
        allowed = set(priorities) if priorities is not None else None
        samples = (
            latency
            for latency, sample_tenant, priority in self.latency_samples
            if (tenant_id is None or sample_tenant == tenant_id)
            and (allowed is None or priority in allowed)
        )
        return percentile(samples, 0.99)

    def summary(self) -> dict[str, object]:
        return {
            "accepted": self.accepted,
            "delivered": self.delivered,
            "failed": self.failed,
            "rejected": self.rejected,
            "stale_rejected": self.stale_rejected,
            "retries": self.retries,
            "cross_generation_callbacks": self.cross_generation_callbacks,
            "delivery_rate": self.delivery_rate,
            "latency_p99_ms": self.latency_p99_ms(),
            "freeze_seal_p99_ms": percentile(self.freeze_seal_ms, 0.99),
            "freeze_drain_p99_ms": percentile(self.freeze_drain_ms, 0.99),
            "resume_p99_ms": percentile(self.resume_ms, 0.99),
        }
