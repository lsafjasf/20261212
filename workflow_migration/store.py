"""Coordination store adapters.

``CoordinatorStore`` is the in-memory reference implementation of the
contract the legacy and the new storage must both provide:

* optimistic per-run version CAS (no lost update),
* per-run generation fences (a fenced access raises instead of serving data),
* per-run worker leases with explicit release,
* an append-only change log used as the ordered CDC source,
* a stable snapshot scan used by the backfill worker.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Dict, Iterator, List, Optional

from .model import (
    Generation,
    MigrationError,
    Route,
    RunRecord,
    StaleGenerationError,
)


@dataclass(frozen=True)
class ChangeEvent:
    """One ordered mutation of one run."""

    seq: int
    run_id: str
    version: int
    checksum: str


@dataclass
class Lease:
    worker_id: str
    run_id: str
    run_version: int
    generation: Generation


class CoordinatorStore:
    def __init__(self, name: str, generation: Generation) -> None:
        self.name = name
        self.generation = generation
        self._lock = threading.RLock()
        self._runs: Dict[str, RunRecord] = {}
        self._fences: Dict[str, int] = {}
        self._leases: Dict[str, Lease] = {}
        self._effects: Dict[str, str] = {}
        self._log: List[ChangeEvent] = []
        self._seq = 0

    # -- fencing ---------------------------------------------------------

    def _check_fence(self, run_id: str, generation: Generation) -> None:
        fenced_epoch = self._fences.get(run_id)
        if fenced_epoch is not None and generation == self.generation:
            raise StaleGenerationError(run_id, generation, fenced_epoch)

    def install_fence(self, run_id: str, epoch: int) -> None:
        with self._lock:
            if run_id in self._leases:
                raise MigrationError(
                    f"cannot fence run {run_id!r} while a lease is held"
                )
            previous = self._fences.get(run_id)
            if previous is not None and previous >= epoch:
                raise MigrationError("fence epoch must strictly increase")
            self._fences[run_id] = epoch

    def is_fenced(self, run_id: str) -> bool:
        with self._lock:
            return run_id in self._fences

    # -- run directory ---------------------------------------------------

    def create_run(self, run_id: str, now_ms: int) -> RunRecord:
        with self._lock:
            if run_id in self._runs:
                raise MigrationError(f"run {run_id!r} already exists")
            record = RunRecord(run_id=run_id, version=1, updated_at_ms=now_ms)
            self._runs[run_id] = record
            self._append_event(record)
            return record.snapshot()

    def get_run(
        self, run_id: str, route: Route
    ) -> RunRecord:
        with self._lock:
            self._check_fence(run_id, route.generation)
            return self._runs[run_id].snapshot()

    def read_run(self, run_id: str) -> RunRecord:
        """Internal read for migration/verification; bypasses the fence."""

        with self._lock:
            return self._runs[run_id].snapshot()

    def scan_runs(self) -> Iterator[RunRecord]:
        """Consistent snapshot scan for backfill (single-lock point-in-time)."""

        with self._lock:
            snapshot = [record.snapshot() for record in self._runs.values()]
        yield from snapshot

    def put_run(
        self,
        record: RunRecord,
        expected_version: int,
        route: Route,
    ) -> RunRecord:
        """Conditional update. Caller must hold the lease for the run."""

        with self._lock:
            self._check_fence(record.run_id, route.generation)
            current = self._runs.get(record.run_id)
            if current is None:
                raise MigrationError(f"unknown run {record.run_id!r}")
            if current.version != expected_version:
                raise MigrationError(
                    f"version CAS lost for {record.run_id!r}: "
                    f"{expected_version} != {current.version}"
                )
            record.version = current.version + 1
            self._runs[record.run_id] = record
            self._append_event(record)
            return record.snapshot()

    def import_run(self, record: RunRecord) -> bool:
        """Idempotent backfill/CDC apply. Returns False when already current."""

        with self._lock:
            current = self._runs.get(record.run_id)
            if current is not None and current.version >= record.version:
                if current.checksum() != record.checksum() and \
                        current.version == record.version:
                    raise MigrationError(
                        f"checksum divergence for {record.run_id!r}"
                    )
                return False
            self._runs[record.run_id] = record.snapshot()
            self._append_event(record)
            return True

    # -- leases ----------------------------------------------------------

    def acquire_lease(
        self, run_id: str, worker_id: str, route: Route
    ) -> Lease:
        with self._lock:
            self._check_fence(run_id, route.generation)
            holder = self._leases.get(run_id)
            if holder is not None and holder.worker_id != worker_id:
                raise MigrationError(f"run {run_id!r} already leased")
            lease = Lease(
                worker_id=worker_id,
                run_id=run_id,
                run_version=self._runs[run_id].version,
                generation=route.generation,
            )
            self._leases[run_id] = lease
            return lease

    def release_lease(self, run_id: str, worker_id: str) -> None:
        with self._lock:
            holder = self._leases.get(run_id)
            if holder is not None and holder.worker_id == worker_id:
                del self._leases[run_id]

    def lease_holder(self, run_id: str) -> Optional[Lease]:
        with self._lock:
            return self._leases.get(run_id)

    # -- idempotent effect ledger ---------------------------------------

    def reserve_effect(self, effect_id: str, worker_id: str) -> bool:
        """Reserve the side-effect idempotency key.

        Returns True when this caller owns the execution; False when
        somebody already reserved/committed it.
        """

        with self._lock:
            owner = self._effects.get(effect_id)
            if owner is not None:
                return False
            self._effects[effect_id] = worker_id
            return True

    def effect_known(self, effect_id: str) -> bool:
        with self._lock:
            return effect_id in self._effects

    # -- change log / CDC ------------------------------------------------

    def _append_event(self, record: RunRecord) -> None:
        self._seq += 1
        self._log.append(
            ChangeEvent(
                seq=self._seq,
                run_id=record.run_id,
                version=record.version,
                checksum=record.checksum(),
            )
        )

    def read_log(self, after_seq: int, limit: int = 512) -> List[ChangeEvent]:
        with self._lock:
            return [
                event for event in self._log
                if event.seq > after_seq
            ][:limit]

    def log_high_watermark(self) -> int:
        with self._lock:
            return self._seq

    def run_count(self) -> int:
        with self._lock:
            return len(self._runs)

    def purge_runs_with_prefix(self, prefix: str) -> int:
        """Remove benchmark/probe runs; never used on production data."""

        with self._lock:
            victims = [
                run_id for run_id in self._runs
                if run_id.startswith(prefix)
            ]
            for run_id in victims:
                del self._runs[run_id]
                self._fences.pop(run_id, None)
                self._leases.pop(run_id, None)
            return len(victims)
