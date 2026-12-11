from __future__ import annotations

import hashlib
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable

from .audit import AuditLog
from .models import (
    AuditEvent,
    AuditEventKind,
    Grant,
    InvalidPermitCountError,
    SemaphoreError,
    StaleFenceError,
    UnknownClusterError,
    WaiterHandle,
    WaiterStatus,
)


@dataclass(frozen=True, slots=True)
class Admission:
    status: str
    waiter: WaiterHandle | None = None
    grant: Grant | None = None

    @property
    def granted(self) -> bool:
        return self.grant is not None


@dataclass(frozen=True, slots=True)
class LeaseViewSnapshot:
    view_id: str
    generation: int
    fence_token: int
    active_cluster: str
    capacity: int
    used_permits: int
    queued: tuple[WaiterHandle, ...]
    active_grants: tuple[Grant, ...]
    checksum: str
    event_seq: int
    taken_at_ns: int

    @property
    def pending_waiters(self) -> int:
        return len(self.queued)


@dataclass(frozen=True, slots=True)
class RouteView:
    generation: int
    fence_token: int
    active_cluster: str
    frozen: bool
    cutover_id: str


class SharedLeaseView:
    """Authoritative lease state shared by every coordination cluster.

    Grants and releases are linearized by one transaction lock. A coordinator
    may only grant with the current route generation, fence token, and active
    cluster id. Enqueueing remains available while a cutover is fenced so new
    requests can wait instead of failing.
    """

    def __init__(
        self,
        capacity: int,
        *,
        view_id: str = "lease-view",
        initial_cluster: str = "cluster-a",
        clock_ns: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self.view_id = view_id
        self._clock_ns = clock_ns
        self._lock = threading.RLock()
        self._changed = threading.Condition(self._lock)
        self._clusters: set[str] = {initial_cluster}
        self._active_cluster = initial_cluster
        self._generation = 1
        self._fence_token = 1
        self._frozen = False
        self._cutover_id = ""
        self._used_permits = 0
        self._next_seq = 0
        self._next_lease = 0
        self._next_waiter = 0
        self._waiters: deque[WaiterHandle] = deque()
        self._waiter_index: dict[str, WaiterHandle] = {}
        self._waiter_status: dict[str, WaiterStatus] = {}
        self._queued_count = 0
        self._grants: dict[str, Grant] = {}
        self._grant_by_request: dict[str, Grant] = {}
        self._released_leases: set[str] = set()
        self._request_state: dict[str, tuple[str, object]] = {}
        self._release_attempts = 0
        self._early_release_attempts = 0
        self._duplicate_release_attempts = 0
        self._events = AuditLog(capacity)

    @property
    def events(self) -> AuditLog:
        return self._events

    def register_cluster(self, cluster_id: str) -> None:
        if not cluster_id:
            raise ValueError("cluster_id must not be empty")
        with self._lock:
            self._clusters.add(cluster_id)

    def route(self) -> RouteView:
        with self._lock:
            return RouteView(
                generation=self._generation,
                fence_token=self._fence_token,
                active_cluster=self._active_cluster,
                frozen=self._frozen,
                cutover_id=self._cutover_id,
            )

    def _validate_route(
        self, cluster_id: str, expected_generation: int | None
    ) -> None:
        if cluster_id not in self._clusters:
            raise UnknownClusterError(f"unknown cluster {cluster_id}")
        if cluster_id != self._active_cluster:
            raise StaleFenceError(
                f"{cluster_id} is not active; active={self._active_cluster}"
            )
        if expected_generation is not None and expected_generation != self._generation:
            raise StaleFenceError(
                f"stale generation {expected_generation}!={self._generation}"
            )

    def _can_grant_locked(self, permits: int) -> bool:
        return (
            not self._frozen
            and permits <= self.capacity - self._used_permits
        )

    def _emit(
        self,
        kind: AuditEventKind,
        *,
        cluster_id: str,
        permits: int = 0,
        lease_id: str = "",
        waiter_id: str = "",
        request_id: str = "",
        holder: str = "",
        cutover_id: str = "",
    ) -> AuditEvent:
        self._next_seq += 1
        event = AuditEvent(
            seq=self._next_seq,
            kind=kind,
            cluster_id=cluster_id,
            generation=self._generation,
            fence_token=self._fence_token,
            permits=permits,
            used_permits=self._used_permits,
            lease_id=lease_id,
            waiter_id=waiter_id,
            request_id=request_id,
            holder=holder,
            cutover_id=cutover_id,
        )
        self._events.append(event)
        return event

    def _new_waiter_id_locked(self) -> str:
        self._next_waiter += 1
        return f"w-{self._next_waiter}"

    def _new_lease_id_locked(self) -> str:
        self._next_lease += 1
        return f"L-{self._generation}-{self._next_lease}"

    def _existing_admission_locked(self, request_id: str) -> Admission | None:
        record = self._request_state.get(request_id)
        if record is None:
            return None
        state, value = record
        if state == "queued":
            return Admission(status="queued", waiter=value)  # type: ignore[arg-type]
        if state == "granted":
            grant = value
            if isinstance(grant, Grant) and grant.lease_id in self._grants:
                return Admission(status="granted", grant=grant)
        raise SemaphoreError(f"request {request_id} is already {state}")

    def _enqueue_locked(
        self,
        *,
        cluster_id: str,
        holder: str,
        permits: int,
        request_id: str,
        waiter_id: str | None,
    ) -> Admission:
        if permits <= 0 or permits > self.capacity:
            raise InvalidPermitCountError(
                f"permits must be in [1, {self.capacity}], got {permits}"
            )
        existing = self._existing_admission_locked(request_id)
        if existing is not None:
            return existing
        waiter_id = waiter_id or self._new_waiter_id_locked()
        if waiter_id in self._waiter_index:
            raise SemaphoreError(f"duplicate waiter id {waiter_id}")
        handle = WaiterHandle(
            waiter_id=waiter_id,
            request_id=request_id,
            holder=holder,
            permits=permits,
            enqueue_seq=self._next_seq + 1,
            admitted_generation=self._generation,
            origin_cluster=cluster_id,
        )
        self._waiters.append(handle)
        self._waiter_index[waiter_id] = handle
        self._waiter_status[waiter_id] = WaiterStatus.QUEUED
        self._request_state[request_id] = ("queued", handle)
        self._queued_count += 1
        self._emit(
            AuditEventKind.ENQUEUE,
            cluster_id=cluster_id,
            permits=permits,
            waiter_id=waiter_id,
            request_id=request_id,
            holder=holder,
        )
        return Admission(status="queued", waiter=handle)

    def enqueue(
        self,
        cluster_id: str,
        holder: str,
        *,
        permits: int = 1,
        request_id: str | None = None,
        waiter_id: str | None = None,
        expected_generation: int | None = None,
    ) -> Admission:
        """Append a request without granting it.

        Enqueueing is allowed while a cutover is frozen, which is what makes
        the three-second admission allowance useful. It still validates the
        route so a stale coordinator cannot admit work after being fenced.
        """

        with self._changed:
            self._validate_route(cluster_id, expected_generation)
            request_id = request_id or self._new_waiter_id_locked()
            return self._enqueue_locked(
                cluster_id=cluster_id,
                holder=holder,
                permits=permits,
                request_id=request_id,
                waiter_id=waiter_id,
            )

    def acquire(
        self,
        cluster_id: str,
        holder: str,
        *,
        permits: int = 1,
        request_id: str | None = None,
        expected_generation: int | None = None,
    ) -> Admission:
        """Grant immediately or enqueue atomically.

        During a fence the request is queued rather than failed. No grant can
        be created until the target cluster owns the next route generation.
        """

        with self._changed:
            self._validate_route(cluster_id, expected_generation)
            if permits <= 0 or permits > self.capacity:
                raise InvalidPermitCountError(
                    f"permits must be in [1, {self.capacity}], got {permits}"
                )
            if request_id is not None:
                existing = self._existing_admission_locked(request_id)
                if existing is not None:
                    return existing
            if self._can_grant_locked(permits):
                request_id = request_id or self._new_waiter_id_locked()
                waiter_id = self._new_waiter_id_locked()
                grant = self._grant_locked(
                    cluster_id=cluster_id,
                    holder=holder,
                    permits=permits,
                    request_id=request_id,
                    waiter_id=waiter_id,
                )
                self._waiter_status[waiter_id] = WaiterStatus.GRANTED
                return Admission(status="granted", grant=grant)
            return self._enqueue_locked(
                cluster_id=cluster_id,
                holder=holder,
                permits=permits,
                request_id=request_id or self._new_waiter_id_locked(),
                waiter_id=None,
            )

    def _grant_locked(
        self,
        *,
        cluster_id: str,
        holder: str,
        permits: int,
        request_id: str,
        waiter_id: str,
    ) -> Grant:
        if not self._can_grant_locked(permits):
            raise SemaphoreError("grant attempted without capacity")
        grant = Grant(
            lease_id=self._new_lease_id_locked(),
            request_id=request_id,
            waiter_id=waiter_id,
            holder=holder,
            permits=permits,
            generation=self._generation,
            fence_token=self._fence_token,
            cluster_id=cluster_id,
            grant_seq=self._next_seq + 1,
        )
        self._grants[grant.lease_id] = grant
        self._grant_by_request[request_id] = grant
        self._request_state[request_id] = ("granted", grant)
        self._used_permits += permits
        self._emit(
            AuditEventKind.GRANT,
            cluster_id=cluster_id,
            permits=permits,
            lease_id=grant.lease_id,
            waiter_id=waiter_id,
            request_id=request_id,
            holder=holder,
        )
        return grant

    def pump(
        self,
        cluster_id: str,
        *,
        limit: int | None = None,
        expected_generation: int | None = None,
        expected_fence: int | None = None,
    ) -> list[Grant]:
        """Grant queued waiters in FIFO order under the active route fence."""

        if limit is not None and limit < 0:
            raise ValueError("limit must be non-negative")
        if limit == 0:
            return []
        grants: list[Grant] = []
        with self._changed:
            self._validate_route(cluster_id, expected_generation)
            if expected_fence is not None and expected_fence != self._fence_token:
                raise StaleFenceError(
                    f"stale fence {expected_fence}!={self._fence_token}"
                )
            if self._frozen:
                raise StaleFenceError("lease view is frozen for cutover")

            while self._waiters and (limit is None or len(grants) < limit):
                waiter = self._waiters.popleft()
                if self._waiter_status.get(waiter.waiter_id) is not WaiterStatus.QUEUED:
                    continue
                if waiter.permits > self.capacity - self._used_permits:
                    self._waiters.appendleft(waiter)
                    break
                self._waiter_status[waiter.waiter_id] = WaiterStatus.GRANTED
                self._queued_count -= 1
                grant = self._grant_locked(
                    cluster_id=cluster_id,
                    holder=waiter.holder,
                    permits=waiter.permits,
                    request_id=waiter.request_id,
                    waiter_id=waiter.waiter_id,
                )
                grants.append(grant)
            if grants:
                self._changed.notify_all()
            return grants

    def release(
        self,
        lease_id: str,
        *,
        holder: str | None = None,
        cluster_id: str = "release-gateway",
    ) -> bool:
        """Release a committed lease exactly once.

        Release intentionally does not require the current route generation:
        a holder granted on the source cluster must remain releasable after
        the target cluster takes over. The lease id and holder are the
        idempotency and ownership boundary.
        """

        with self._changed:
            self._release_attempts += 1
            grant = self._grants.get(lease_id)
            if grant is None:
                if lease_id in self._released_leases:
                    self._duplicate_release_attempts += 1
                else:
                    self._early_release_attempts += 1
                return False
            if holder is not None and holder != grant.holder:
                self._early_release_attempts += 1
                return False
            del self._grants[lease_id]
            self._grant_by_request.pop(grant.request_id, None)
            self._released_leases.add(lease_id)
            self._request_state[grant.request_id] = ("released", grant)
            self._waiter_status[grant.waiter_id] = WaiterStatus.RELEASED
            self._used_permits -= grant.permits
            self._emit(
                AuditEventKind.RELEASE,
                cluster_id=cluster_id,
                permits=grant.permits,
                lease_id=grant.lease_id,
                waiter_id=grant.waiter_id,
                request_id=grant.request_id,
                holder=grant.holder,
            )
            self._changed.notify_all()
            return True

    @property
    def release_stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "attempts": self._release_attempts,
                "early": self._early_release_attempts,
                "duplicate": self._duplicate_release_attempts,
            }

    def cancel(
        self,
        waiter_id: str,
        *,
        cluster_id: str,
        expected_generation: int | None = None,
    ) -> bool:
        with self._changed:
            self._validate_route(cluster_id, expected_generation)
            if self._waiter_status.get(waiter_id) is not WaiterStatus.QUEUED:
                return False
            handle = self._waiter_index[waiter_id]
            self._waiter_status[waiter_id] = WaiterStatus.CANCELLED
            self._request_state[handle.request_id] = ("cancelled", handle)
            self._queued_count -= 1
            self._emit(
                AuditEventKind.CANCEL,
                cluster_id=cluster_id,
                waiter_id=waiter_id,
                request_id=handle.request_id,
                holder=handle.holder,
            )
            return True

    @property
    def generation(self) -> int:
        with self._lock:
            return self._generation

    @property
    def fence_token(self) -> int:
        with self._lock:
            return self._fence_token

    @property
    def active_cluster(self) -> str:
        with self._lock:
            return self._active_cluster

    @property
    def used_permits(self) -> int:
        with self._lock:
            return self._used_permits

    @property
    def queued_count(self) -> int:
        with self._lock:
            return self._queued_count

    @property
    def active_grants(self) -> tuple[Grant, ...]:
        with self._lock:
            return tuple(self._grants.values())

    def get_grant(self, lease_id: str) -> Grant | None:
        with self._lock:
            return self._grants.get(lease_id)

    def grant_for_request(self, request_id: str) -> Grant | None:
        with self._lock:
            grant = self._grant_by_request.get(request_id)
            if grant is None:
                return None
            return grant if grant.lease_id in self._grants else None

    def record_prepare(
        self,
        cluster_id: str,
        *,
        cutover_id: str,
        expected_generation: int | None = None,
    ) -> None:
        with self._lock:
            self._validate_route(cluster_id, expected_generation)
            self._emit(
                AuditEventKind.PREPARE,
                cluster_id=cluster_id,
                cutover_id=cutover_id,
            )

    @property
    def waiters(self) -> tuple[WaiterHandle, ...]:
        with self._lock:
            return tuple(
                waiter
                for waiter in self._waiters
                if self._waiter_status.get(waiter.waiter_id)
                is WaiterStatus.QUEUED
            )

    def snapshot(self) -> LeaseViewSnapshot:
        with self._lock:
            queued = tuple(
                waiter
                for waiter in self._waiters
                if self._waiter_status.get(waiter.waiter_id)
                is WaiterStatus.QUEUED
            )
            grants = tuple(
                sorted(self._grants.values(), key=lambda item: item.lease_id)
            )
            digest = hashlib.sha256()
            self._hash_field(digest, self.view_id)
            self._hash_field(digest, str(self.capacity))
            self._hash_field(digest, str(self._used_permits))
            for waiter in queued:
                self._hash_field(digest, "W")
                self._hash_field(digest, waiter.waiter_id)
                self._hash_field(digest, waiter.request_id)
                self._hash_field(digest, waiter.holder)
                self._hash_field(digest, str(waiter.permits))
            for grant in grants:
                self._hash_field(digest, "G")
                self._hash_field(digest, grant.lease_id)
                self._hash_field(digest, grant.request_id)
                self._hash_field(digest, grant.holder)
                self._hash_field(digest, str(grant.permits))
            return LeaseViewSnapshot(
                view_id=self.view_id,
                generation=self._generation,
                fence_token=self._fence_token,
                active_cluster=self._active_cluster,
                capacity=self.capacity,
                used_permits=self._used_permits,
                queued=queued,
                active_grants=grants,
                checksum=digest.hexdigest(),
                event_seq=self._next_seq,
                taken_at_ns=self._clock_ns(),
            )

    @staticmethod
    def _hash_field(digest: "hashlib._Hash", value: str) -> None:
        data = value.encode("utf-8")
        digest.update(len(data).to_bytes(4, "big"))
        digest.update(data)

    def freeze(
        self,
        cluster_id: str,
        *,
        expected_generation: int,
        cutover_id: str,
    ) -> int:
        """Atomically stop new grant commits on the source cluster.

        Requests already holding the transaction lock have committed before
        the fence. Requests that arrive afterwards may enqueue but cannot
        receive a permit until ``switch`` publishes the target route.
        """

        if not cutover_id:
            raise ValueError("cutover_id must not be empty")
        with self._changed:
            self._validate_route(cluster_id, expected_generation)
            if self._frozen:
                if self._cutover_id == cutover_id:
                    return self._fence_token
                raise SemaphoreError(
                    f"view already frozen by {self._cutover_id}"
                )
            self._frozen = True
            self._cutover_id = cutover_id
            self._fence_token += 1
            self._emit(
                AuditEventKind.FENCE,
                cluster_id=cluster_id,
                cutover_id=cutover_id,
            )
            self._changed.notify_all()
            return self._fence_token

    def switch(
        self,
        target_cluster: str,
        *,
        cutover_id: str,
        expected_fence: int | None = None,
    ) -> RouteView:
        """Publish the target route at a single linearization point."""

        with self._changed:
            if not self._frozen or self._cutover_id != cutover_id:
                raise SemaphoreError(
                    f"cutover {cutover_id!r} is not the active fence"
                )
            if target_cluster not in self._clusters:
                raise UnknownClusterError(f"unknown cluster {target_cluster}")
            if target_cluster == self._active_cluster:
                raise SemaphoreError("target cluster is already active")
            if expected_fence is not None and expected_fence != self._fence_token:
                raise StaleFenceError(
                    f"stale cutover fence {expected_fence}!={self._fence_token}"
                )
            self._active_cluster = target_cluster
            self._generation += 1
            self._fence_token += 1
            self._frozen = False
            self._cutover_id = ""
            self._emit(
                AuditEventKind.SWITCH,
                cluster_id=target_cluster,
                cutover_id=cutover_id,
            )
            self._changed.notify_all()
            return self.route()

    def abort(
        self,
        source_cluster: str,
        *,
        cutover_id: str,
    ) -> RouteView:
        with self._changed:
            if not self._frozen or self._cutover_id != cutover_id:
                raise SemaphoreError(
                    f"cutover {cutover_id!r} is not the active fence"
                )
            if source_cluster != self._active_cluster:
                raise StaleFenceError("only the active source can abort")
            self._generation += 1
            self._fence_token += 1
            self._frozen = False
            self._cutover_id = ""
            self._emit(
                AuditEventKind.ABORT,
                cluster_id=source_cluster,
                cutover_id=cutover_id,
            )
            self._changed.notify_all()
            return self.route()
