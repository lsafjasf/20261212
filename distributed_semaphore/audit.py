from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable

from .models import AuditEvent, AuditEventKind


@dataclass(slots=True)
class AuditReport:
    ok: bool
    violations: list[str] = field(default_factory=list)
    event_count: int = 0
    grants: int = 0
    releases: int = 0
    enqueues: int = 0
    duplicate_holds: int = 0
    early_releases: int = 0
    duplicate_releases: int = 0
    max_active_slots: int = 0
    max_active_permits: int = 0
    final_active_slots: int = 0
    final_active_permits: int = 0

    def as_dict(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "violations": list(self.violations),
            "event_count": self.event_count,
            "grants": self.grants,
            "releases": self.releases,
            "enqueues": self.enqueues,
            "duplicate_holds": self.duplicate_holds,
            "early_releases": self.early_releases,
            "duplicate_releases": self.duplicate_releases,
            "max_active_slots": self.max_active_slots,
            "max_active_permits": self.max_active_permits,
            "final_active_slots": self.final_active_slots,
            "final_active_permits": self.final_active_permits,
        }


class AuditLog:
    """Replays the event stream and checks lease-safety invariants.

    The audit is deliberately independent from mutable semaphore state. It
    catches a duplicate grant even if the live dictionaries were overwritten,
    and it rejects a release that has no matching committed grant.
    """

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._events: list[AuditEvent] = []

    @property
    def events(self) -> list[AuditEvent]:
        return self._events

    def append(self, event: AuditEvent) -> None:
        self._events.append(event)

    def extend(self, events: Iterable[AuditEvent]) -> None:
        self._events.extend(events)

    def clear(self) -> None:
        self._events.clear()

    def validate(self) -> AuditReport:
        active: dict[str, AuditEvent] = {}
        active_by_request: dict[str, str] = {}
        active_by_waiter: dict[str, str] = {}
        ever_enqueued: set[str] = set()
        active_permits = 0
        report = AuditReport(ok=True, event_count=len(self._events))
        last_seq = -1

        for event in self._events:
            if event.seq <= last_seq:
                self._violate(report, f"non-monotonic seq {event.seq} after {last_seq}")
            last_seq = event.seq

            if event.kind is AuditEventKind.ENQUEUE:
                report.enqueues += 1
                if event.waiter_id in ever_enqueued:
                    self._violate(
                        report, f"duplicate enqueue for waiter {event.waiter_id}"
                    )
                ever_enqueued.add(event.waiter_id)
                continue

            if event.kind is AuditEventKind.GRANT:
                report.grants += 1
                duplicate = False
                if event.lease_id in active:
                    duplicate = True
                    report.duplicate_holds += 1
                    self._violate(
                        report, f"duplicate active lease {event.lease_id}"
                    )
                if event.request_id in active_by_request:
                    duplicate = True
                    report.duplicate_holds += 1
                    self._violate(
                        report,
                        f"request {event.request_id} granted while already active",
                    )
                waiter_lease = active_by_waiter.get(event.waiter_id)
                if waiter_lease is not None:
                    duplicate = True
                    report.duplicate_holds += 1
                    self._violate(
                        report,
                        f"waiter {event.waiter_id} already granted as {waiter_lease}",
                    )
                if duplicate:
                    continue
                active[event.lease_id] = event
                active_by_request[event.request_id] = event.lease_id
                active_by_waiter[event.waiter_id] = event.lease_id
                active_permits += event.permits
                if active_permits > self.capacity:
                    self._violate(
                        report,
                        f"capacity exceeded: {active_permits}>{self.capacity}",
                    )
                report.max_active_slots = max(
                    report.max_active_slots, len(active)
                )
                report.max_active_permits = max(
                    report.max_active_permits, active_permits
                )
                continue

            if event.kind is AuditEventKind.RELEASE:
                report.releases += 1
                grant = active.get(event.lease_id)
                if grant is None:
                    report.early_releases += 1
                    self._violate(
                        report, f"release before/without grant {event.lease_id}"
                    )
                    continue
                if event.permits > grant.permits:
                    report.early_releases += 1
                    self._violate(
                        report,
                        f"release {event.permits}>{grant.permits} for {event.lease_id}",
                    )
                    continue
                if grant.permits > event.permits:
                    report.early_releases += 1
                    self._violate(
                        report,
                        f"partial release {event.permits}/{grant.permits} for "
                        f"{event.lease_id}",
                    )
                    continue
                if event.holder and event.holder != grant.holder:
                    report.early_releases += 1
                    self._violate(
                        report,
                        f"release holder mismatch for {event.lease_id}",
                    )
                    continue
                del active[event.lease_id]
                active_by_request.pop(grant.request_id, None)
                active_by_waiter.pop(grant.waiter_id, None)
                active_permits -= grant.permits
                continue

            if event.kind is AuditEventKind.CANCEL:
                if event.waiter_id in active_by_waiter:
                    self._violate(
                        report,
                        f"cancel of already granted waiter {event.waiter_id}",
                    )

        report.final_active_slots = len(active)
        report.final_active_permits = active_permits
        report.ok = not report.violations
        return report

    @staticmethod
    def _violate(report: AuditReport, message: str) -> None:
        if len(report.violations) < 1000:
            report.violations.append(message)
