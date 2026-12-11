"""Value objects exposed by the callback registry."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum, IntEnum
from typing import Any, Awaitable, Callable


class Priority(IntEnum):
    """Dispatch order. Lower values are served first."""

    HIGH = 0
    NORMAL = 1
    LOW = 2


class TenantState(str, Enum):
    """Tenant lifecycle states visible to operators."""

    ACTIVE = "active"
    FREEZING = "freezing"
    FROZEN = "frozen"
    CLOSED = "closed"


Callback = Callable[["Notification"], Awaitable[None] | None]


@dataclass(frozen=True, slots=True)
class TenantConfig:
    """Per-tenant delivery and freeze policy.

    ``low_priority_max_delay`` is a deadline, not a sleep. Low-priority work is
    postponed while higher-priority work exists, then promoted before it can
    exceed this budget.
    """

    max_pending: int = 10_000
    max_attempts: int = 3
    retry_backoff: float = 0.01
    low_priority_max_delay: float = 12.0
    low_priority_promotion_margin: float = 0.25
    freeze_timeout: float = 12.0
    resume_timeout: float = 6.0


@dataclass(frozen=True, slots=True)
class Notification:
    """An accepted notification.

    ``generation`` is captured at acceptance time. Delivery is only valid while
    the tenant still owns that generation.
    """

    id: int
    tenant_id: str
    generation: int
    priority: Priority
    payload: Any
    accepted_at: float
    deadline_at: float | None = None

    @property
    def accepted_monotonic(self) -> float:
        return self.accepted_at

    def age_ms(self, now: float | None = None) -> float:
        return ((time.monotonic() if now is None else now) - self.accepted_at) * 1_000.0


@dataclass(slots=True)
class DeliveryReceipt:
    """Handle returned by ``submit`` for observing delivery."""

    notification: Notification
    _done: asyncio.Future[None] = field(repr=False, compare=False)

    @property
    def id(self) -> int:
        return self.notification.id

    @property
    def generation(self) -> int:
        return self.notification.generation

    @property
    def delivered(self) -> bool:
        return self._done.done() and not self._done.cancelled() and self._done.exception() is None

    async def wait(self, timeout: float | None = None) -> None:
        """Wait until the callback succeeds, raising its final exception."""

        if timeout is None:
            await asyncio.shield(self._done)
        else:
            await asyncio.wait_for(asyncio.shield(self._done), timeout)


@dataclass(frozen=True, slots=True)
class FreezeReport:
    """Timing evidence produced by one freeze transition."""

    tenant_id: str
    generation: int
    sealed_at: float
    drained_at: float
    started_at: float
    queued_at_seal: int
    in_flight_at_seal: int

    @property
    def seal_ms(self) -> float:
        return (self.sealed_at - self.started_at) * 1_000.0

    @property
    def drain_ms(self) -> float:
        return (self.drained_at - self.sealed_at) * 1_000.0

    @property
    def duration_ms(self) -> float:
        return (self.drained_at - self.started_at) * 1_000.0


@dataclass(frozen=True, slots=True)
class ResumeReport:
    """Timing evidence produced by one resume transition."""

    tenant_id: str
    previous_generation: int
    generation: int
    started_at: float
    active_at: float

    @property
    def duration_ms(self) -> float:
        return (self.active_at - self.started_at) * 1_000.0

    @property
    def lease(self) -> TenantLease:
        return TenantLease(self.tenant_id, self.generation)

    @property
    def previous_lease(self) -> TenantLease:
        return TenantLease(self.tenant_id, self.previous_generation)


@dataclass(frozen=True, slots=True)
class TenantSnapshot:
    """Consistent point-in-time tenant view for health and tests."""

    tenant_id: str
    state: TenantState
    generation: int
    pending: int
    in_flight: int
    subscriber_generation: int | None
    accepted: int
    delivered: int
    rejected: int
    failed: int


@dataclass(frozen=True, slots=True)
class TenantLease:
    """Generation-scoped capability returned by create/resume.

    Old leases cannot submit into a newer generation. This is the primary
    guard against cross-generation callbacks.
    """

    tenant_id: str
    generation: int
