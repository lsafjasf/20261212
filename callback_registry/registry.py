"""Async callback registry with per-tenant generational freeze."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import itertools
import time
from collections import deque
from dataclasses import dataclass
from typing import Any

from .errors import (
    CallbackRegistryError,
    FrozenTenantError,
    InvalidTenantStateError,
    NoSubscriberError,
    QueueFullError,
    StaleGenerationError,
    TenantExistsError,
    TenantNotFoundError,
    TransitionTimeoutError,
)
from .metrics import RegistryMetrics
from .models import (
    Callback,
    DeliveryReceipt,
    FreezeReport,
    Notification,
    Priority,
    ResumeReport,
    TenantConfig,
    TenantLease,
    TenantSnapshot,
    TenantState,
)


@dataclass(slots=True)
class _WorkItem:
    notification: Notification
    callback: Callback
    sequence: int
    done: asyncio.Future[None]
    attempts: int = 0


def _validate_config(config: TenantConfig) -> None:
    if config.max_pending < 1:
        raise ValueError("max_pending must be positive")
    if config.max_attempts < 1:
        raise ValueError("max_attempts must be positive")
    if config.retry_backoff < 0:
        raise ValueError("retry_backoff must be non-negative")
    if config.low_priority_max_delay <= 0:
        raise ValueError("low_priority_max_delay must be positive")
    if config.low_priority_promotion_margin < 0:
        raise ValueError("low_priority_promotion_margin must be non-negative")
    if config.freeze_timeout <= 0 or config.resume_timeout <= 0:
        raise ValueError("transition timeouts must be positive")


class _Tenant:
    """One tenant, one dispatcher, one generation clock."""

    def __init__(
        self,
        tenant_id: str,
        callback: Callback | None,
        config: TenantConfig,
        metrics: RegistryMetrics,
    ) -> None:
        _validate_config(config)
        self.tenant_id = tenant_id
        self.config = config
        self.metrics = metrics
        self.callback = callback
        self.generation = 1
        self.state = TenantState.ACTIVE
        self.pending = 0
        self.in_flight = 0
        self.accepted = 0
        self.delivered = 0
        self.failed = 0
        self.rejected = 0
        self._sequence = itertools.count(1)
        self._high: deque[_WorkItem] = deque()
        self._normal: deque[_WorkItem] = deque()
        self._low: deque[_WorkItem] = deque()
        self._condition = asyncio.Condition()
        self._transition_lock = asyncio.Lock()
        self._sealed_at: float | None = None
        self._last_freeze: FreezeReport | None = None
        self._loop = asyncio.get_running_loop()
        self._worker = self._loop.create_task(
            self._dispatch_loop(), name=f"callback-registry:{tenant_id}"
        )

    @property
    def lease(self) -> TenantLease:
        return TenantLease(self.tenant_id, self.generation)

    async def submit(
        self,
        payload: Any,
        priority: Priority,
        expected_generation: int | None,
    ) -> DeliveryReceipt:
        now = time.monotonic()
        async with self._condition:
            if (
                expected_generation is not None
                and expected_generation != self.generation
            ):
                self.rejected += 1
                self.metrics.record_rejected(stale=True)
                raise StaleGenerationError(
                    f"tenant {self.tenant_id!r} moved from generation "
                    f"{expected_generation} to {self.generation}"
                )
            if self.state is not TenantState.ACTIVE:
                self.rejected += 1
                self.metrics.record_rejected()
                raise FrozenTenantError(
                    f"tenant {self.tenant_id!r} is {self.state.value}"
                )
            if self.callback is None:
                self.rejected += 1
                self.metrics.record_rejected()
                raise NoSubscriberError(
                    f"tenant {self.tenant_id!r} has no callback for "
                    f"generation {self.generation}"
                )
            if self.pending >= self.config.max_pending:
                self.rejected += 1
                self.metrics.record_rejected()
                raise QueueFullError(
                    f"tenant {self.tenant_id!r} queue is full "
                    f"({self.config.max_pending})"
                )

            notification_id = next(self._sequence)
            deadline_at = (
                now + self.config.low_priority_max_delay
                if priority is Priority.LOW
                else None
            )
            notification = Notification(
                id=notification_id,
                tenant_id=self.tenant_id,
                generation=self.generation,
                priority=priority,
                payload=payload,
                accepted_at=now,
                deadline_at=deadline_at,
            )
            done: asyncio.Future[None] = self._loop.create_future()
            item = _WorkItem(
                notification=notification,
                callback=self.callback,
                sequence=notification_id,
                done=done,
            )
            if priority is Priority.HIGH:
                self._high.append(item)
            elif priority is Priority.NORMAL:
                self._normal.append(item)
            else:
                self._low.append(item)
            self.pending += 1
            self.accepted += 1
            self.metrics.record_accepted()
            self._condition.notify_all()
            return DeliveryReceipt(notification=notification, _done=done)

    async def register(
        self, callback: Callback, expected_generation: int | None = None
    ) -> TenantLease:
        async with self._condition:
            if (
                expected_generation is not None
                and expected_generation != self.generation
            ):
                self.metrics.record_rejected(stale=True)
                raise StaleGenerationError(
                    f"tenant {self.tenant_id!r} is at generation "
                    f"{self.generation}, lease is {expected_generation}"
                )
            if self.state is not TenantState.ACTIVE:
                raise FrozenTenantError(
                    f"cannot register callback while tenant is {self.state.value}"
                )
            self.callback = callback
            return self.lease

    async def snapshot(self) -> TenantSnapshot:
        async with self._condition:
            return TenantSnapshot(
                tenant_id=self.tenant_id,
                state=self.state,
                generation=self.generation,
                pending=self.pending,
                in_flight=self.in_flight,
                subscriber_generation=(
                    self.generation if self.callback is not None else None
                ),
                accepted=self.accepted,
                delivered=self.delivered,
                rejected=self.rejected,
                failed=self.failed,
            )

    def _try_pop_locked(self, now: float) -> _WorkItem | None:
        margin = self.config.low_priority_promotion_margin
        if self._low:
            deadline = self._low[0].notification.deadline_at
            if deadline is not None and now >= deadline - margin:
                return self._low.popleft()
        if self._high:
            return self._high.popleft()
        if self._normal:
            return self._normal.popleft()
        if self._low:
            return self._low.popleft()
        return None

    async def freeze(
        self,
        timeout: float | None = None,
        expected_generation: int | None = None,
    ) -> FreezeReport:
        started_at = time.monotonic()
        budget = self.config.freeze_timeout if timeout is None else timeout
        if budget <= 0:
            raise ValueError("timeout must be positive")

        async with self._transition_lock:
            if self.state is TenantState.CLOSED:
                raise InvalidTenantStateError(
                    f"tenant {self.tenant_id!r} is closed"
                )
            if (
                expected_generation is not None
                and expected_generation != self.generation
            ):
                raise StaleGenerationError(
                    f"tenant {self.tenant_id!r} is at generation "
                    f"{self.generation}, lease is {expected_generation}"
                )
            if self.state is TenantState.FROZEN:
                if self._last_freeze is not None:
                    return self._last_freeze
                raise InvalidTenantStateError(
                    f"tenant {self.tenant_id!r} is frozen without a report"
                )

            async with self._condition:
                if self.state is TenantState.ACTIVE:
                    self.state = TenantState.FREEZING
                    self._sealed_at = time.monotonic()
                    self._condition.notify_all()
                sealed_at = self._sealed_at or time.monotonic()
                queued_at_seal = self.pending - self.in_flight
                in_flight_at_seal = self.in_flight

                deadline = started_at + budget
                while self.pending:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TransitionTimeoutError(
                            f"tenant {self.tenant_id!r} did not drain within "
                            f"{budget:.3f}s ({self.pending} pending)"
                        )
                    try:
                        await asyncio.wait_for(
                            self._condition.wait(), timeout=remaining
                        )
                    except TimeoutError as exc:
                        raise TransitionTimeoutError(
                            f"tenant {self.tenant_id!r} did not drain within "
                            f"{budget:.3f}s ({self.pending} pending)"
                        ) from exc

                self.state = TenantState.FROZEN
                drained_at = time.monotonic()
                self._condition.notify_all()

            report = FreezeReport(
                tenant_id=self.tenant_id,
                generation=self.generation,
                sealed_at=sealed_at,
                drained_at=drained_at,
                started_at=started_at,
                queued_at_seal=max(0, queued_at_seal),
                in_flight_at_seal=in_flight_at_seal,
            )
            self._last_freeze = report
            self.metrics.record_freeze(report.seal_ms, report.drain_ms)
            return report

    async def resume(
        self,
        callback: Callback | None,
        timeout: float | None = None,
        expected_generation: int | None = None,
    ) -> ResumeReport:
        started_at = time.monotonic()
        budget = self.config.resume_timeout if timeout is None else timeout
        if budget <= 0:
            raise ValueError("timeout must be positive")

        async with self._transition_lock:
            if self.state is TenantState.CLOSED:
                raise InvalidTenantStateError(
                    f"tenant {self.tenant_id!r} is closed"
                )
            if (
                expected_generation is not None
                and expected_generation != self.generation
            ):
                raise StaleGenerationError(
                    f"tenant {self.tenant_id!r} is at generation "
                    f"{self.generation}, lease is {expected_generation}"
                )
            if self.state is not TenantState.FROZEN:
                raise InvalidTenantStateError(
                    f"tenant {self.tenant_id!r} must be drained and frozen "
                    f"before resume (state={self.state.value})"
                )

            async with self._condition:
                if self.pending:
                    raise InvalidTenantStateError(
                        f"tenant {self.tenant_id!r} still has {self.pending} "
                        "pending notifications"
                    )
                if (time.monotonic() - started_at) > budget:
                    raise TransitionTimeoutError(
                        f"tenant {self.tenant_id!r} resume exceeded {budget:.3f}s"
                    )
                previous_generation = self.generation
                self.generation += 1
                self.callback = callback
                self.state = TenantState.ACTIVE
                self._sealed_at = None
                self._last_freeze = None
                active_at = time.monotonic()
                self._condition.notify_all()

            report = ResumeReport(
                tenant_id=self.tenant_id,
                previous_generation=previous_generation,
                generation=self.generation,
                started_at=started_at,
                active_at=active_at,
            )
            self.metrics.record_resume(report.duration_ms)
            return report

    async def _dispatch_loop(self) -> None:
        while True:
            async with self._condition:
                while True:
                    if self.state is TenantState.CLOSED and self.pending == 0:
                        return
                    item = self._try_pop_locked(time.monotonic())
                    if item is not None:
                        self.in_flight += 1
                        break
                    if self.state is TenantState.CLOSED:
                        return
                    await self._condition.wait()
            try:
                await self._deliver(item)
            except asyncio.CancelledError:
                if not item.done.done():
                    item.done.cancel()
                async with self._condition:
                    self.pending -= 1
                    self.in_flight -= 1
                    self._condition.notify_all()
                raise
            except Exception as exc:
                if not item.done.done():
                    item.done.set_exception(exc)
                self.metrics.record_failed()
                async with self._condition:
                    self.failed += 1
                    self.pending -= 1
                    self.in_flight -= 1
                    self._condition.notify_all()
            else:
                async with self._condition:
                    self.pending -= 1
                    self.in_flight -= 1
                    self._condition.notify_all()

    async def _deliver(self, item: _WorkItem) -> None:
        notification = item.notification
        last_error: BaseException | None = None
        for attempt in range(1, self.config.max_attempts + 1):
            async with self._condition:
                if self.generation != notification.generation:
                    self.metrics.record_cross_generation_callback()
                    error = StaleGenerationError(
                        f"notification {notification.id} belongs to generation "
                        f"{notification.generation}, tenant is at {self.generation}"
                    )
                    if not item.done.done():
                        item.done.set_exception(error)
                    self.failed += 1
                    self.metrics.record_failed()
                    return

            item.attempts = attempt
            try:
                result = item.callback(notification)
                if inspect.isawaitable(result):
                    await result
            except asyncio.CancelledError:
                if not item.done.done():
                    item.done.cancel()
                raise
            except Exception as exc:
                last_error = exc
                if attempt < self.config.max_attempts:
                    self.metrics.record_retry()
                    await asyncio.sleep(
                        self.config.retry_backoff * (2 ** (attempt - 1))
                    )
                continue

            latency_ms = notification.age_ms()
            self.metrics.record_delivered(
                tenant_id=self.tenant_id,
                priority=notification.priority,
                latency_ms=latency_ms,
            )
            async with self._condition:
                self.delivered += 1
                if not item.done.done():
                    item.done.set_result(None)
            return

        error = last_error or CallbackRegistryError("callback failed")
        if not item.done.done():
            item.done.set_exception(error)
        async with self._condition:
            self.failed += 1
            self.metrics.record_failed()

    async def close(self, timeout: float | None = None) -> None:
        if self.state is TenantState.ACTIVE:
            with contextlib.suppress(TransitionTimeoutError):
                await self.freeze(timeout)

        async with self._transition_lock:
            if self.state is TenantState.CLOSED:
                return
            async with self._condition:
                self.state = TenantState.CLOSED
                queued = [
                    *self._high,
                    *self._normal,
                    *self._low,
                ]
                self._high.clear()
                self._normal.clear()
                self._low.clear()
                self.pending = max(0, self.pending - len(queued))
                self._condition.notify_all()

            self._worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._worker
            for item in queued:
                if not item.done.done():
                    item.done.set_exception(
                        CallbackRegistryError(
                            f"tenant {self.tenant_id!r} closed before delivery"
                        )
                    )


class CallbackRegistry:
    """Owns tenants and exposes generation-scoped callback operations.

    Freeze and resume are serialized per tenant. There is no registry-wide
    delivery lock, so a draining tenant cannot delay a healthy tenant.
    """

    def __init__(self, default_config: TenantConfig | None = None) -> None:
        self._default_config = default_config or TenantConfig()
        _validate_config(self._default_config)
        self._tenants: dict[str, _Tenant] = {}
        self._map_lock = asyncio.Lock()
        self._metrics = RegistryMetrics()
        self._closed = False

    @property
    def metrics(self) -> RegistryMetrics:
        return self._metrics

    def __len__(self) -> int:
        return len(self._tenants)

    async def create_tenant(
        self,
        tenant_id: str,
        callback: Callback | None,
        config: TenantConfig | None = None,
    ) -> TenantLease:
        if not tenant_id:
            raise ValueError("tenant_id must not be empty")
        async with self._map_lock:
            if self._closed:
                raise InvalidTenantStateError("registry is closed")
            if tenant_id in self._tenants:
                raise TenantExistsError(f"tenant {tenant_id!r} already exists")
            tenant = _Tenant(
                tenant_id=tenant_id,
                callback=callback,
                config=config or self._default_config,
                metrics=self._metrics,
            )
            self._tenants[tenant_id] = tenant
            return tenant.lease

    def _resolve(
        self, tenant: str | TenantLease
    ) -> tuple[_Tenant, int | None]:
        if isinstance(tenant, TenantLease):
            tenant_id = tenant.tenant_id
            expected_generation: int | None = tenant.generation
        else:
            tenant_id = tenant
            expected_generation = None
        try:
            return self._tenants[tenant_id], expected_generation
        except KeyError as exc:
            raise TenantNotFoundError(f"tenant {tenant_id!r} is not registered") from exc

    async def submit(
        self,
        tenant: str | TenantLease,
        payload: Any,
        priority: Priority | int = Priority.NORMAL,
    ) -> DeliveryReceipt:
        resolved, expected_generation = self._resolve(tenant)
        try:
            normalized_priority = Priority(priority)
        except ValueError as exc:
            raise ValueError(f"unknown priority: {priority!r}") from exc
        return await resolved.submit(
            payload=payload,
            priority=normalized_priority,
            expected_generation=expected_generation,
        )

    async def register(
        self, tenant: str | TenantLease, callback: Callback
    ) -> TenantLease:
        resolved, expected_generation = self._resolve(tenant)
        return await resolved.register(callback, expected_generation)

    async def freeze(
        self,
        tenant: str | TenantLease,
        timeout: float | None = None,
    ) -> FreezeReport:
        resolved, expected_generation = self._resolve(tenant)
        return await resolved.freeze(
            timeout=timeout,
            expected_generation=expected_generation,
        )

    async def resume(
        self,
        tenant: str | TenantLease,
        callback: Callback | None,
        timeout: float | None = None,
    ) -> ResumeReport:
        resolved, expected_generation = self._resolve(tenant)
        return await resolved.resume(
            callback=callback,
            timeout=timeout,
            expected_generation=expected_generation,
        )

    async def snapshot(self, tenant: str | TenantLease) -> TenantSnapshot:
        resolved, _ = self._resolve(tenant)
        return await resolved.snapshot()

    async def snapshots(self) -> list[TenantSnapshot]:
        tenants = list(self._tenants.values())
        return [await tenant.snapshot() for tenant in tenants]

    async def close(self, timeout: float | None = None) -> None:
        async with self._map_lock:
            if self._closed:
                return
            self._closed = True
            tenants = list(self._tenants.values())
        results = await asyncio.gather(
            *(tenant.close(timeout) for tenant in tenants),
            return_exceptions=True,
        )
        errors = [result for result in results if isinstance(result, BaseException)]
        if errors:
            raise CallbackRegistryError(
                f"failed to close {len(errors)} tenant(s): {errors[0]!r}"
            ) from errors[0]

    async def __aenter__(self) -> CallbackRegistry:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()
