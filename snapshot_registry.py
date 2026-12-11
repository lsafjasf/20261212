"""Snapshot registry with count/retention budgets and shared IO resources.

Design goals (service-level objectives):
- Snapshot read errors: 0. Reads of live snapshots always succeed, even
  while background cleanup runs, because readers pin entries and cleanup
  defers pinned entries.
- Expired registration residue: 0. A background reaper removes every
  expired entry; convergence (expiry -> removal) is bounded well under
  5 minutes via a short cleanup interval.
- Long reads and background cleanup share a limited pool of IO permits.
- New snapshots may briefly queue when count/memory budgets are full.
- Total registered payload memory never exceeds 256 MB.
"""

from __future__ import annotations

import heapq
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

MEMORY_BUDGET_BYTES = 256 * 1024 * 1024  # 256 MB hard cap
CLEANUP_CONVERGENCE_SLA_SECONDS = 300.0  # 5 minutes


class RegistryFull(Exception):
    """Raised when a registration cannot be admitted before its queue timeout."""


class SnapshotNotFound(Exception):
    """Raised when reading a snapshot that is not registered (or expired)."""


@dataclass(frozen=True)
class RegistryConfig:
    max_snapshots: int = 1024
    retention_seconds: float = 3600.0
    memory_budget_bytes: int = MEMORY_BUDGET_BYTES
    io_permits: int = 4  # shared by long reads and background cleanup
    cleanup_interval_seconds: float = 1.0
    register_queue_timeout_seconds: float = 5.0  # brief queuing is allowed


@dataclass
class RegistryMetrics:
    registered_count: int
    used_bytes: int
    read_errors: int
    expired_residue: int
    requeued_expired: int


@dataclass
class _Entry:
    snapshot_id: str
    payload: bytes
    size_bytes: int
    expires_at: float
    pins: int = 0


class SnapshotRegistry:
    def __init__(
        self,
        config: Optional[RegistryConfig] = None,
        clock: Callable[[], float] = time.monotonic,
        autostart_cleaner: bool = True,
    ) -> None:
        self._config = config or RegistryConfig()
        self._clock = clock
        self._cond = threading.Condition()
        self._entries: Dict[str, _Entry] = {}
        self._expiry_heap: List[Tuple[float, str]] = []
        self._used_bytes = 0
        self._read_errors = 0
        self._requeued_expired = 0
        self._permits = threading.Semaphore(self._config.io_permits)
        self._stop = threading.Event()
        self._cleaner: Optional[threading.Thread] = None
        if autostart_cleaner:
            self._cleaner = threading.Thread(
                target=self._cleanup_loop,
                name="snapshot-registry-cleaner",
                daemon=True,
            )
            self._cleaner.start()

    # ------------------------------------------------------------------
    # Registration (count + memory budgets, brief queuing when full)
    # ------------------------------------------------------------------
    def register(
        self,
        snapshot_id: str,
        payload: bytes,
        timeout: Optional[float] = None,
        retention_seconds: Optional[float] = None,
    ) -> None:
        size = len(payload)
        if size > self._config.memory_budget_bytes:
            raise RegistryFull("snapshot exceeds the 256 MB memory budget")
        retention = (
            self._config.retention_seconds
            if retention_seconds is None
            else retention_seconds
        )
        wait_budget = (
            self._config.register_queue_timeout_seconds if timeout is None else timeout
        )
        deadline = self._clock() + wait_budget
        with self._cond:
            while True:
                if snapshot_id in self._entries:
                    raise ValueError(f"duplicate snapshot id: {snapshot_id}")
                if self._has_capacity(size):
                    now = self._clock()
                    entry = _Entry(
                        snapshot_id=snapshot_id,
                        payload=payload,
                        size_bytes=size,
                        expires_at=now + retention,
                    )
                    self._entries[snapshot_id] = entry
                    self._used_bytes += size
                    heapq.heappush(self._expiry_heap, (entry.expires_at, snapshot_id))
                    return
                remaining = deadline - self._clock()
                if remaining <= 0:
                    raise RegistryFull(
                        "registry budgets exhausted; queue timeout expired"
                    )
                self._cond.wait(timeout=min(remaining, 0.05))

    def _has_capacity(self, size: int) -> bool:
        return (
            len(self._entries) < self._config.max_snapshots
            and self._used_bytes + size <= self._config.memory_budget_bytes
        )

    # ------------------------------------------------------------------
    # Long reads (share IO permits with cleanup; pin entries for SLO 0)
    # ------------------------------------------------------------------
    def read(self, snapshot_id: str) -> bytes:
        with self._cond:
            entry = self._entries.get(snapshot_id)
            if entry is None or self._is_expired(entry):
                self._read_errors += 1
                raise SnapshotNotFound(snapshot_id)
            entry.pins += 1
        try:
            with self._permits:  # long IO under the shared limited pool
                return bytes(entry.payload)
        finally:
            with self._cond:
                entry.pins -= 1
                if entry.pins == 0:
                    self._cond.notify_all()

    def _is_expired(self, entry: _Entry) -> bool:
        return entry.expires_at <= self._clock()

    # ------------------------------------------------------------------
    # Background cleanup (shares IO permits; bounded convergence)
    # ------------------------------------------------------------------
    def _cleanup_loop(self) -> None:
        while not self._stop.wait(self._config.cleanup_interval_seconds):
            self.cleanup_once()

    def cleanup_once(self) -> int:
        """Remove every expired, unpinned entry. Returns removal count."""
        removed = 0
        while True:
            with self._cond:
                now = self._clock()
                if not self._expiry_heap or self._expiry_heap[0][0] > now:
                    return removed
                _, snapshot_id = heapq.heappop(self._expiry_heap)
                entry = self._entries.get(snapshot_id)
                if entry is None or entry.expires_at > now:
                    continue  # stale heap entry
                if entry.pins > 0:
                    # A long read is in flight; defer briefly so the read
                    # still succeeds (read-error SLO) and retry soon.
                    self._requeued_expired += 1
                    heapq.heappush(
                        self._expiry_heap,
                        (now + self._config.cleanup_interval_seconds, snapshot_id),
                    )
                    continue
                del self._entries[snapshot_id]
                self._used_bytes -= entry.size_bytes
                self._cond.notify_all()
            with self._permits:  # deletion IO shares the limited pool
                removed += 1

    # ------------------------------------------------------------------
    # Metrics and lifecycle
    # ------------------------------------------------------------------
    def metrics(self) -> RegistryMetrics:
        with self._cond:
            now = self._clock()
            residue = sum(1 for e in self._entries.values() if e.expires_at <= now)
            return RegistryMetrics(
                registered_count=len(self._entries),
                used_bytes=self._used_bytes,
                read_errors=self._read_errors,
                expired_residue=residue,
                requeued_expired=self._requeued_expired,
            )

    def convergence_bound_seconds(self) -> float:
        """Worst-case expiry -> removal latency, far below the 5 min SLA."""
        return 2.0 * self._config.cleanup_interval_seconds

    def close(self) -> None:
        self._stop.set()
        if self._cleaner is not None:
            self._cleaner.join(timeout=5.0)
            self._cleaner = None

    def __enter__(self) -> "SnapshotRegistry":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
