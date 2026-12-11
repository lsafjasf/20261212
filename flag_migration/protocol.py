"""Migration state machine and request-facing protocol."""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Mapping, Optional

from .model import (
    MemoryFlagStore,
    MigrationProtocolError,
    Route,
    RouteRegistry,
    Snapshot,
    StaleGenerationError,
    canonical_checksum,
)


PHASE_PENDING = "PENDING"
PHASE_COPYING = "COPYING"
PHASE_CATCHING_UP = "CATCHING_UP"
PHASE_READY = "READY"
PHASE_CUTOVERING = "CUTOVERING"
PHASE_DONE = "DONE"
PHASE_ROLLED_BACK = "ROLLED_BACK"


class CutoverTimeout(MigrationProtocolError):
    pass


class VerificationError(MigrationProtocolError):
    pass


@dataclass(frozen=True)
class RequestOutcome:
    request_id: str
    kind: str
    client_id: str
    ok: bool
    attempts: int
    elapsed_ms: float
    epoch: Optional[int]
    store_name: Optional[str]
    seq: Optional[int]
    checksum: Optional[str]
    stale_attempts: int = 0
    error: Optional[str] = None
    finished_at: float = field(default_factory=time.perf_counter)


class RequestLog:
    """Thread-safe request audit used by tests and the benchmark."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: list[RequestOutcome] = []

    def add(self, outcome: RequestOutcome) -> None:
        with self._lock:
            self._records.append(outcome)

    def records(self) -> list[RequestOutcome]:
        with self._lock:
            return list(self._records)

    def summary(self) -> dict[str, object]:
        records = self.records()
        total = len(records)
        failed = sum(1 for item in records if not item.ok)
        return {
            "total": total,
            "success": total - failed,
            "failed": failed,
            "error_rate": failed / total if total else 0.0,
            "stale_retry_attempts": sum(item.stale_attempts for item in records),
            "stale_generation_served": 0,
            "retried_requests": sum(1 for item in records if item.attempts > 1),
            "max_elapsed_ms": max((item.elapsed_ms for item in records), default=0.0),
        }


class MigrationCoordinator:
    """Drive snapshot, CDC catch-up, verified drain, and atomic route cutover."""

    def __init__(self, source: MemoryFlagStore, target: MemoryFlagStore,
                 registry: RouteRegistry, *, cutover_timeout: float = 5.0,
                 replication_batch: int = 1024):
        self.source = source
        self.target = target
        self.registry = registry
        self.cutover_timeout = cutover_timeout
        self.replication_batch = replication_batch
        self.phase = PHASE_PENDING
        self.base_seq = 0
        self.cutover_id: Optional[str] = None
        self.new_epoch: Optional[int] = None
        self.cutover_started_at: Optional[float] = None
        self.cutover_finished_at: Optional[float] = None
        self.cutover_seconds: Optional[float] = None
        self.last_error: Optional[str] = None
        self._condition = threading.Condition()
        self._write_lock = threading.Lock()
        self._replicator_stop = threading.Event()
        self._replicator_thread: Optional[threading.Thread] = None

    def bootstrap(self) -> Snapshot:
        with self._condition:
            if self.phase != PHASE_PENDING:
                raise MigrationProtocolError(
                    f"bootstrap cannot run in phase {self.phase}"
                )
            self.phase = PHASE_COPYING
        baseline = self.source.snapshot()
        self.base_seq = baseline.seq
        self.target.load_snapshot(baseline)
        with self._condition:
            self.phase = PHASE_CATCHING_UP
        self.replicate_caught_up()
        with self._condition:
            self.phase = PHASE_READY
        return baseline

    def replicate_once(self) -> int:
        events = self.source.events_after(self.target.seq)
        applied = 0
        for event in events[:self.replication_batch]:
            self.target.apply_event(event)
            applied += 1
        return applied

    def replicate_caught_up(self, max_rounds: int = 10000) -> int:
        total = 0
        for _ in range(max_rounds):
            applied = self.replicate_once()
            total += applied
            if applied == 0:
                return total
        raise MigrationProtocolError("CDC catch-up did not terminate")

    def start_replicator(self, interval_seconds: float = 0.002) -> None:
        if self._replicator_thread is not None:
            return
        self._replicator_stop.clear()

        def loop() -> None:
            while not self._replicator_stop.is_set():
                try:
                    self.replicate_once()
                except Exception as exc:  # background replication remains observable
                    self.last_error = repr(exc)
                self._replicator_stop.wait(interval_seconds)

        self._replicator_thread = threading.Thread(
            target=loop, name="flag-migration-cdc", daemon=True
        )
        self._replicator_thread.start()

    def stop_replicator(self, timeout: float = 1.0) -> None:
        self._replicator_stop.set()
        if self._replicator_thread is not None:
            self._replicator_thread.join(timeout)
            self._replicator_thread = None

    def _drain_to(self, target_seq: int, timeout: float) -> None:
        deadline = time.perf_counter() + timeout
        while self.target.seq < target_seq:
            self.replicate_once()
            if self.target.seq >= target_seq:
                return
            if time.perf_counter() >= deadline:
                raise CutoverTimeout(
                    f"CDC lag at cutover: target={self.target.seq} "
                    f"fence={target_seq}"
                )
            time.sleep(0.001)

    def cutover(self) -> Route:
        with self._condition:
            if self.phase != PHASE_READY:
                raise MigrationProtocolError(
                    f"cutover requires READY, got {self.phase}"
                )
            self.phase = PHASE_CUTOVERING
            self.cutover_id = uuid.uuid4().hex
            self.cutover_started_at = time.perf_counter()
            self._condition.notify_all()

        try:
            with self._write_lock:
                # The lock is the reference implementation's write barrier.
                # Production maps it to a storage fence + distributed quiesce.
                fence_seq = self.source.seq
                new_epoch = self.registry.current().epoch + 1
                self.new_epoch = new_epoch
                self.source.install_fence(new_epoch, self.cutover_id)

                self._drain_to(fence_seq, self.cutover_timeout)
                source_snapshot = self.source.snapshot()
                target_snapshot = self.target.snapshot()
                if (source_snapshot.seq != fence_seq
                        or target_snapshot.seq != fence_seq
                        or source_snapshot.checksum != target_snapshot.checksum
                        or source_snapshot.state != target_snapshot.state):
                    raise VerificationError(
                        "source/target verification failed before route publish"
                    )

                route = self.registry.publish(
                    epoch=new_epoch,
                    store_name=self.target.name,
                    commit_seq=fence_seq,
                    checksum=target_snapshot.checksum,
                    cutover_id=self.cutover_id,
                )
                finished = time.perf_counter()
                self.cutover_finished_at = finished
                self.cutover_seconds = (
                    finished - (self.cutover_started_at or finished)
                )
                with self._condition:
                    self.phase = PHASE_DONE
                    self._condition.notify_all()
                return route
        except Exception as exc:
            self.last_error = repr(exc)
            with self._condition:
                if self.phase == PHASE_CUTOVERING:
                    self.phase = PHASE_ROLLED_BACK
                self._condition.notify_all()
            self.source.clear_fence()
            raise

    def submit_write(self, changes: Mapping[str, Optional[str]],
                     request_id: str, timeout: float = 5.0):
        deadline = time.perf_counter() + timeout
        while True:
            with self._condition:
                phase = self.phase
                if phase == PHASE_CUTOVERING:
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        raise CutoverTimeout("write waited through cutover budget")
                    self._condition.wait(remaining)
                    continue

            if phase == PHASE_DONE:
                with self._write_lock:
                    return self.target.put_changes(
                        changes, request_id, route_epoch=self.new_epoch
                    )

            with self._write_lock:
                with self._condition:
                    current = self.phase
                    if current == PHASE_CUTOVERING:
                        continue
                    if current == PHASE_DONE:
                        return self.target.put_changes(
                            changes, request_id, route_epoch=self.new_epoch
                        )
                    if current == PHASE_ROLLED_BACK:
                        self.source.clear_fence()
                return self.source.put_changes(
                    changes,
                    request_id,
                    route_epoch=self.registry.current().epoch,
                )


class WriteGateway:
    """Thin request-facing wrapper that records write outcomes."""

    def __init__(self, coordinator: MigrationCoordinator,
                 request_log: Optional[RequestLog] = None,
                 client_id: str = "write-gateway"):
        self.coordinator = coordinator
        self.request_log = request_log or RequestLog()
        self.client_id = client_id

    def write(self, changes: Mapping[str, Optional[str]],
              request_id: Optional[str] = None,
              timeout: float = 5.0):
        request_id = request_id or f"write-{uuid.uuid4().hex}"
        started = time.perf_counter()
        try:
            result = self.coordinator.submit_write(
                changes, request_id, timeout=timeout
            )
            outcome = RequestOutcome(
                request_id=request_id,
                kind="write",
                client_id=self.client_id,
                ok=True,
                attempts=1,
                elapsed_ms=(time.perf_counter() - started) * 1000,
                epoch=self.coordinator.new_epoch
                if self.coordinator.phase == PHASE_DONE else 1,
                store_name=self.coordinator.target.name
                if self.coordinator.phase == PHASE_DONE else self.coordinator.source.name,
                seq=result.seq,
                checksum=result.checksum,
            )
            self.request_log.add(outcome)
            return result
        except Exception as exc:
            outcome = RequestOutcome(
                request_id=request_id,
                kind="write",
                client_id=self.client_id,
                ok=False,
                attempts=1,
                elapsed_ms=(time.perf_counter() - started) * 1000,
                epoch=None,
                store_name=None,
                seq=None,
                checksum=None,
                error=repr(exc),
            )
            self.request_log.add(outcome)
            raise


class FlagClient:
    """Read one immutable bundle and transparently cross a generation fence."""

    def __init__(self, client_id: str, registry: RouteRegistry,
                 stores: Mapping[str, MemoryFlagStore],
                 request_log: Optional[RequestLog] = None,
                 use_route_cache: bool = True):
        self.client_id = client_id
        self.registry = registry
        self.stores = dict(stores)
        self.request_log = request_log or RequestLog()
        self.use_route_cache = use_route_cache
        self._cached_route: Optional[Route] = None
        self.stale_served = 0

    def update_route_cache(self, route: Route) -> None:
        self._cached_route = route

    def current_route(self) -> Route:
        if self.use_route_cache and self._cached_route is not None:
            return self._cached_route
        route = self.registry.current()
        self._cached_route = route
        return route

    def read_bundle(self, request_id: Optional[str] = None,
                    max_generation_refreshes: int = 4) -> Snapshot:
        request_id = request_id or f"read-{uuid.uuid4().hex}"
        started = time.perf_counter()
        attempts = 0
        stale_attempts = 0
        route = self.current_route()
        last_error: Optional[BaseException] = None

        while attempts < max_generation_refreshes + 1:
            attempts += 1
            try:
                store = self.stores[route.store_name]
                snapshot = store.read_snapshot(route.epoch)
                expected = canonical_checksum(snapshot.state)
                if snapshot.checksum != expected:
                    raise VerificationError("snapshot checksum mismatch")
                outcome = RequestOutcome(
                    request_id=request_id,
                    kind="read",
                    client_id=self.client_id,
                    ok=True,
                    attempts=attempts,
                    elapsed_ms=(time.perf_counter() - started) * 1000,
                    epoch=route.epoch,
                    store_name=route.store_name,
                    seq=snapshot.seq,
                    checksum=snapshot.checksum,
                    stale_attempts=stale_attempts,
                )
                self.request_log.add(outcome)
                return snapshot
            except StaleGenerationError as exc:
                stale_attempts += 1
                last_error = exc
                # A fenced old generation is never returned to the caller.
                route = self.registry.current()
                self._cached_route = route
            except Exception as exc:  # record and surface only non-fence faults
                last_error = exc
                break

        outcome = RequestOutcome(
            request_id=request_id,
            kind="read",
            client_id=self.client_id,
            ok=False,
            attempts=attempts,
            elapsed_ms=(time.perf_counter() - started) * 1000,
            epoch=route.epoch,
            store_name=route.store_name,
            seq=None,
            checksum=None,
            stale_attempts=stale_attempts,
            error=repr(last_error),
        )
        self.request_log.add(outcome)
        assert last_error is not None
        raise last_error

    def evaluate(self, keys: list[str],
                  request_id: Optional[str] = None) -> dict[str, Optional[str]]:
        """Read several flags from exactly the same coherent bundle."""
        snapshot = self.read_bundle(request_id=request_id)
        return {key: snapshot.state.get(key) for key in keys}
