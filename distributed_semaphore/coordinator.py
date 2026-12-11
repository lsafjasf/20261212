from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable

from .lease_view import Admission, LeaseViewSnapshot, RouteView, SharedLeaseView
from .models import Grant, SemaphoreError, StaleFenceError, WaiterHandle


@dataclass(slots=True)
class MigrationPlan:
    cutover_id: str
    source_cluster: str
    target_cluster: str
    source_generation: int
    snapshot: LeaseViewSnapshot
    prepared_at_ns: int
    fence_token: int | None = None
    frozen_at_ns: int | None = None
    switched_at_ns: int | None = None
    target_recovered_at_ns: int | None = None
    target_recovered_handles: int = 0
    route: RouteView | None = None

    @property
    def prepared(self) -> bool:
        return self.fence_token is None


class ClusterCoordinator:
    """A source or target coordination cluster over one shared lease view."""

    def __init__(self, cluster_id: str, view: SharedLeaseView) -> None:
        if not cluster_id:
            raise ValueError("cluster_id must not be empty")
        self.cluster_id = cluster_id
        self.view = view
        view.register_cluster(cluster_id)
        route = view.route()
        self._generation = route.generation
        self._fence = route.fence_token
        self._handles: dict[str, WaiterHandle] = {}
        self._active_grants: dict[str, Grant] = {}
        self._completed: set[str] = set()
        self._crashed = False

    @property
    def generation(self) -> int:
        return self._generation

    @property
    def fence_token(self) -> int:
        return self._fence

    @property
    def crashed(self) -> bool:
        return self._crashed

    @property
    def recovered_handle_count(self) -> int:
        return len(self._handles)

    @property
    def recovered_active_grant_count(self) -> int:
        return len(self._active_grants)

    @property
    def completed_handle_count(self) -> int:
        return len(self._completed)

    def _ensure_alive(self) -> None:
        if self._crashed:
            raise SemaphoreError(f"cluster {self.cluster_id} is unavailable")

    def adopt_route(self, route: RouteView | None = None) -> RouteView:
        current = route or self.view.route()
        self._generation = current.generation
        self._fence = current.fence_token
        return current

    def acquire(
        self,
        holder: str,
        *,
        permits: int = 1,
        request_id: str | None = None,
    ) -> Admission:
        self._ensure_alive()
        admission = self.view.acquire(
            self.cluster_id,
            holder,
            permits=permits,
            request_id=request_id,
            expected_generation=self._generation,
        )
        self._track_admission(admission)
        return admission

    def enqueue(
        self,
        holder: str,
        *,
        permits: int = 1,
        request_id: str | None = None,
        waiter_id: str | None = None,
    ) -> Admission:
        self._ensure_alive()
        admission = self.view.enqueue(
            self.cluster_id,
            holder,
            permits=permits,
            request_id=request_id,
            waiter_id=waiter_id,
            expected_generation=self._generation,
        )
        self._track_admission(admission)
        return admission

    def pump(self, *, limit: int | None = None) -> list[Grant]:
        self._ensure_alive()
        grants = self.view.pump(
            self.cluster_id,
            limit=limit,
            expected_generation=self._generation,
            expected_fence=self._fence,
        )
        for grant in grants:
            self._active_grants[grant.lease_id] = grant
        return grants

    def release(self, lease_id: str, *, holder: str | None = None) -> bool:
        self._ensure_alive()
        grant = self.view.get_grant(lease_id)
        released = self.view.release(
            lease_id, holder=holder, cluster_id=self.cluster_id
        )
        if released and grant is not None:
            self._active_grants.pop(lease_id, None)
            if grant.waiter_id in self._handles:
                self._completed.add(grant.waiter_id)
        return released

    def cancel(self, waiter_id: str) -> bool:
        self._ensure_alive()
        return self.view.cancel(
            waiter_id,
            cluster_id=self.cluster_id,
            expected_generation=self._generation,
        )

    def recover_handles(
        self, snapshot: LeaseViewSnapshot | None = None
    ) -> int:
        self._ensure_alive()
        if snapshot is not None:
            self._handles.clear()
            self._active_grants.clear()
            self._completed.clear()
            for waiter in snapshot.queued:
                self._handles.setdefault(waiter.waiter_id, waiter)
            for grant in snapshot.active_grants:
                self._active_grants.setdefault(grant.lease_id, grant)
        for waiter in self.view.waiters:
            self._handles.setdefault(waiter.waiter_id, waiter)
        self._active_grants.clear()
        for grant in self.view.active_grants:
            self._active_grants.setdefault(grant.lease_id, grant)
        return len(self._handles)

    def crash(self) -> None:
        self._crashed = True

    def _track_admission(self, admission: Admission) -> None:
        if admission.waiter is not None:
            self._handles.setdefault(admission.waiter.waiter_id, admission.waiter)
        if admission.grant is not None:
            self._active_grants.setdefault(
                admission.grant.lease_id, admission.grant
            )


class StateMigrator:
    """Coordinates a fenced source-to-target migration of one lease view."""

    def __init__(
        self,
        source: ClusterCoordinator,
        target: ClusterCoordinator,
        *,
        clock_ns: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        if source.view is not target.view:
            raise ValueError("source and target must share the same lease view")
        if source.cluster_id == target.cluster_id:
            raise ValueError("source and target cluster ids must differ")
        self.source = source
        self.target = target
        self.view = source.view
        self._clock_ns = clock_ns
        self._counter = 0

    @property
    def shared_view_id(self) -> str:
        return self.view.view_id

    def prepare(self) -> MigrationPlan:
        route = self.view.route()
        if route.active_cluster != self.source.cluster_id:
            raise StaleFenceError(
                f"source {self.source.cluster_id} is not active"
            )
        if route.frozen:
            raise SemaphoreError("lease view is already frozen")
        self._counter += 1
        cutover_id = (
            f"{self.view.view_id}:cutover:{route.generation}:{self._counter}"
        )
        snapshot = self.view.snapshot()
        self.view.record_prepare(
            self.source.cluster_id,
            cutover_id=cutover_id,
            expected_generation=route.generation,
        )
        recovered = self.target.recover_handles(snapshot)
        return MigrationPlan(
            cutover_id=cutover_id,
            source_cluster=self.source.cluster_id,
            target_cluster=self.target.cluster_id,
            source_generation=route.generation,
            snapshot=snapshot,
            prepared_at_ns=self._clock_ns(),
            target_recovered_handles=recovered,
        )

    def freeze(self, plan: MigrationPlan) -> int:
        if plan.fence_token is not None:
            raise SemaphoreError("migration plan has already been frozen")
        fence = self.view.freeze(
            self.source.cluster_id,
            expected_generation=plan.source_generation,
            cutover_id=plan.cutover_id,
        )
        plan.fence_token = fence
        plan.frozen_at_ns = self._clock_ns()
        self.source.adopt_route()
        return fence

    def switch(self, plan: MigrationPlan) -> RouteView:
        if plan.fence_token is None:
            raise SemaphoreError("migration must be frozen before switch")
        route = self.view.switch(
            self.target.cluster_id,
            cutover_id=plan.cutover_id,
            expected_fence=plan.fence_token,
        )
        plan.route = route
        plan.switched_at_ns = self._clock_ns()
        self.target.adopt_route(route)
        return route

    def recover_target(self, plan: MigrationPlan) -> int:
        if plan.switched_at_ns is None:
            raise SemaphoreError("target cannot recover before route switch")
        count = self.target.recover_handles()
        plan.target_recovered_handles = count
        plan.target_recovered_at_ns = self._clock_ns()
        return count

    def abort(self, plan: MigrationPlan) -> RouteView:
        if plan.fence_token is None:
            raise SemaphoreError("migration is not frozen")
        route = self.view.abort(
            self.source.cluster_id, cutover_id=plan.cutover_id
        )
        plan.fence_token = None
        plan.route = route
        self.source.adopt_route(route)
        return route

    def migrate(self) -> MigrationPlan:
        plan = self.prepare()
        self.freeze(plan)
        self.switch(plan)
        self.recover_target(plan)
        return plan
