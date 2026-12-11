"""Versioned flag-state primitives and in-process storage adapters.

The production deployment replaces ``MemoryFlagStore`` with adapters for the
old and new KV/document stores.  The protocol only depends on atomic batch
commit, ordered change events, and a consistent snapshot.
"""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass
from typing import Mapping, Optional


class MigrationProtocolError(RuntimeError):
    """Base class for protocol violations."""


class StaleGenerationError(MigrationProtocolError):
    """A reader or writer used a route generation fenced by the store."""

    def __init__(self, route_epoch: int, fenced_epoch: int, store_name: str):
        super().__init__(
            f"stale generation {route_epoch} on {store_name}; "
            f"fenced at generation {fenced_epoch}"
        )
        self.route_epoch = route_epoch
        self.fenced_epoch = fenced_epoch
        self.store_name = store_name


class SequenceGapError(MigrationProtocolError):
    pass


def canonical_checksum(state: Mapping[str, Optional[str]]) -> str:
    """Return a deterministic SHA-256 checksum for a complete flag bundle."""

    digest = hashlib.sha256()
    for key in sorted(state):
        value = state[key]
        digest.update(key.encode("utf-8"))
        digest.update(b"\x00")
        if value is not None:
            digest.update(value.encode("utf-8"))
        digest.update(b"\x00")
    return digest.hexdigest()


def estimate_state_bytes(state: Mapping[str, Optional[str]]) -> int:
    """Approximate logical bytes, including a conservative per-key overhead."""

    return sum(32 + len(key.encode("utf-8")) + len((value or "").encode("utf-8"))
               for key, value in state.items())


@dataclass(frozen=True)
class Snapshot:
    """One coherent, complete flag combination at one commit sequence."""

    seq: int
    state: Mapping[str, Optional[str]]
    checksum: str


@dataclass(frozen=True)
class ChangeEvent:
    """One atomic flag mutation in the source change log."""

    seq: int
    changes: Mapping[str, Optional[str]]
    request_id: str


@dataclass(frozen=True)
class Route:
    """Immutable routing decision for one migration generation."""

    epoch: int
    route_version: int
    store_name: str
    commit_seq: int
    checksum: str
    cutover_id: Optional[str] = None


@dataclass
class CommitResult:
    seq: int
    checksum: str
    request_id: str


class RouteRegistry:
    """Linearizable small control plane for the migration route pointer."""

    def __init__(self, initial_store: str, initial_seq: int = 0,
                 initial_checksum: str = ""):
        self._lock = threading.Condition(threading.RLock())
        self._route = Route(
            epoch=1,
            route_version=1,
            store_name=initial_store,
            commit_seq=initial_seq,
            checksum=initial_checksum,
        )

    def current(self) -> Route:
        with self._lock:
            return self._route

    def publish(self, epoch: int, store_name: str, commit_seq: int,
                checksum: str, cutover_id: str) -> Route:
        with self._lock:
            if epoch <= self._route.epoch:
                raise MigrationProtocolError(
                    f"route epoch must increase: {self._route.epoch} -> {epoch}"
                )
            route = Route(
                epoch=epoch,
                route_version=self._route.route_version + 1,
                store_name=store_name,
                commit_seq=commit_seq,
                checksum=checksum,
                cutover_id=cutover_id,
            )
            self._route = route
            self._lock.notify_all()
            return route

    def wait_for_epoch(self, epoch: int, timeout: float) -> Route:
        with self._lock:
            if not self._lock.wait_for(
                lambda: self._route.epoch >= epoch, timeout=timeout
            ):
                raise TimeoutError(f"route generation {epoch} not published")
            return self._route


class MemoryFlagStore:
    """In-memory transactional flag store with an ordered change log."""

    def __init__(self, name: str, read_delay: float = 0.0,
                 write_delay: float = 0.0):
        self.name = name
        self.read_delay = read_delay
        self.write_delay = write_delay
        self._lock = threading.RLock()
        self._state: dict[str, Optional[str]] = {}
        self._seq = 0
        self._events: list[ChangeEvent] = []
        self._fence_epoch: Optional[int] = None
        self._fence_id: Optional[str] = None
        self.aux_bytes = 0

    @property
    def seq(self) -> int:
        with self._lock:
            return self._seq

    @property
    def fence_epoch(self) -> Optional[int]:
        with self._lock:
            return self._fence_epoch

    def logical_bytes(self) -> int:
        with self._lock:
            return estimate_state_bytes(self._state)

    def _delay(self, seconds: float) -> None:
        if seconds:
            threading.Event().wait(seconds)

    def snapshot(self) -> Snapshot:
        """Return an internal consistent snapshot without generation checks."""
        with self._lock:
            self._delay(self.read_delay)
            state = dict(self._state)
            return Snapshot(self._seq, state, canonical_checksum(state))

    def read_snapshot(self, route_epoch: Optional[int] = None) -> Snapshot:
        """Read through the migration fence and return one complete bundle."""
        with self._lock:
            self._delay(self.read_delay)
            if (self._fence_epoch is not None and route_epoch is not None
                    and route_epoch < self._fence_epoch):
                raise StaleGenerationError(
                    route_epoch, self._fence_epoch, self.name
                )
            state = dict(self._state)
            return Snapshot(self._seq, state, canonical_checksum(state))

    def put_changes(self, changes: Mapping[str, Optional[str]],
                    request_id: str,
                    route_epoch: Optional[int] = None) -> CommitResult:
        """Atomically apply a complete batch and assign the next sequence."""
        if not changes:
            raise ValueError("a flag write must contain at least one change")
        with self._lock:
            self._delay(self.write_delay)
            if (self._fence_epoch is not None and route_epoch is not None
                    and route_epoch < self._fence_epoch):
                raise StaleGenerationError(
                    route_epoch, self._fence_epoch, self.name
                )
            self._seq += 1
            for key, value in changes.items():
                if value is None:
                    self._state.pop(key, None)
                else:
                    self._state[key] = value
            event = ChangeEvent(self._seq, dict(changes), request_id)
            self._events.append(event)
            checksum = canonical_checksum(self._state)
            return CommitResult(self._seq, checksum, request_id)

    def load_snapshot(self, snapshot: Snapshot) -> None:
        """Load a baseline snapshot while preserving its commit sequence."""
        with self._lock:
            if self._state or self._seq != 0:
                raise MigrationProtocolError(
                    f"{self.name} already contains migration baseline data"
                )
            self._state = dict(snapshot.state)
            self._seq = snapshot.seq
            if canonical_checksum(self._state) != snapshot.checksum:
                raise MigrationProtocolError("baseline checksum mismatch")

    def events_after(self, seq: int) -> list[ChangeEvent]:
        with self._lock:
            return [event for event in self._events if event.seq > seq]

    def apply_event(self, event: ChangeEvent) -> bool:
        """Apply an ordered CDC event; duplicate/late events are rejected."""
        with self._lock:
            if event.seq <= self._seq:
                return False
            if event.seq != self._seq + 1:
                raise SequenceGapError(
                    f"{self.name} expected seq {self._seq + 1}, "
                    f"got {event.seq}"
                )
            for key, value in event.changes.items():
                if value is None:
                    self._state.pop(key, None)
                else:
                    self._state[key] = value
            self._seq = event.seq
            self.aux_bytes += len(str(event.seq).encode()) + sum(
                len(k.encode()) + len((v or "").encode())
                for k, v in event.changes.items()
            )
            return True

    def install_fence(self, epoch: int, cutover_id: str) -> int:
        with self._lock:
            if self._fence_epoch is not None:
                raise MigrationProtocolError("store already fenced")
            self._fence_epoch = epoch
            self._fence_id = cutover_id
            return self._seq

    def clear_fence(self) -> None:
        with self._lock:
            self._fence_epoch = None
            self._fence_id = None
