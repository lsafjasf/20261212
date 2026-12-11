"""Migration orchestration.

The migrator never touches a run while a worker holds its lease.  A run only
changes generation when:

1. its new-store copy has the exact version and checksum of the old-store
   record (a fully committed step boundary),
2. no worker lease is held on either store,
3. the old store has a generation fence installed,
4. the router repin is published under a new epoch.

Therefore an in-flight run always resumes from one completed step, and a
fenced reader transparently retries against the new generation instead of
returning mixed-generation state.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable, List, Optional

from .model import Generation, MigrationError, RunRecord
from .router import Router
from .store import CoordinatorStore


@dataclass
class MigrationConfig:
    cdc_batch_size: int = 512
    lease_drain_timeout_s: float = 5.0
    drain_poll_interval_s: float = 0.002
    verify_sampling: int = 0  # 0 means verify every run


@dataclass
class MigrationStats:
    backfilled: int = 0
    cdc_events_applied: int = 0
    runs_cut_over: int = 0
    fence_stale_retries_observed: int = 0
    verification_failures: int = 0
    cutover_ms: float = 0.0
    total_ms: float = 0.0
    per_run_cutover_ms: List[float] = field(default_factory=list)


class Migrator:
    def __init__(
        self,
        old_store: CoordinatorStore,
        new_store: CoordinatorStore,
        router: Router,
        config: Optional[MigrationConfig] = None,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._old = old_store
        self._new = new_store
        self._router = router
        self._config = config or MigrationConfig()
        self._clock = clock
        self._cdc_position = 0
        self.stats = MigrationStats()

    # -- phase 1: baseline + CDC catch-up --------------------------------

    def backfill_baseline(self) -> int:
        count = 0
        for record in self._old.scan_runs():
            if self._new.import_run(record):
                count += 1
            pin = self._router.get_pin(record.run_id)
            if pin is None:
                self._router.pin(
                    record.run_id, Generation.OLD, record
                )
        self.stats.backfilled += count
        self._cdc_position = self._old.log_high_watermark()
        return count

    def apply_cdc(self, drain: bool = False) -> int:
        """Apply ordered change events from the old store.

        Events must be applied in strict ``seq`` order; a gap aborts the
        migration rather than silently skipping a step.
        """

        applied = 0
        while True:
            batch = self._old.read_log(
                self._cdc_position, self._config.cdc_batch_size
            )
            if not batch:
                break
            expected_seq = self._cdc_position + 1
            for event in batch:
                if event.seq != expected_seq:
                    raise MigrationError(
                        f"CDC gap: expected seq {expected_seq}, "
                        f"got {event.seq}"
                    )
                record = self._old.read_run(event.run_id)
                # The live record may already be newer than this event; the
                # ordered log position is still applied idempotently, and the
                # pre-cutover verification proves final state equality.
                if record.version < event.version:
                    raise MigrationError(
                        f"CDC event newer than source state for {event.run_id}"
                    )
                if self._new.import_run(record):
                    applied += 1
                expected_seq += 1
            self._cdc_position = batch[-1].seq
            if not drain:
                break
        self.stats.cdc_events_applied += applied
        return applied

    # -- verification ----------------------------------------------------

    def verify_copies(self) -> bool:
        ok = True
        for old_record in self._old.scan_runs():
            new_record = self._new.read_run(old_record.run_id)
            same_version = new_record.version == old_record.version
            same_checksum = new_record.checksum() == old_record.checksum()
            same_steps = set(new_record.steps) == set(old_record.steps)
            if not (same_version and same_checksum and same_steps):
                self.stats.verification_failures += 1
                ok = False
        return ok

    # -- phase 2: per-run cutover ----------------------------------------

    def cutover(self) -> MigrationStats:
        start = self._clock()
        epoch = self._router.begin_cutover()

        self.apply_cdc(drain=True)
        if not self.verify_copies():
            raise MigrationError("pre-cutover verification failed")

        for record in self._old.scan_runs():
            self._cut_over_run(record.run_id, epoch)

        self._router.finish_cutover()
        self.stats.cutover_ms = (self._clock() - start) * 1000.0
        return self.stats

    def _cut_over_run(self, run_id: str, epoch: int) -> None:
        run_start = self._clock()
        self._wait_lease_drained(run_id)

        old_record = self._old.read_run(run_id)
        new_record = self._new.read_run(run_id)
        if new_record.version != old_record.version or \
                new_record.checksum() != old_record.checksum():
            raise MigrationError(
                f"run {run_id!r} not in sync at cutover"
            )

        self._old.install_fence(run_id, epoch)
        self._router.repin(run_id, new_record, epoch)
        self.stats.runs_cut_over += 1
        self.stats.per_run_cutover_ms.append(
            (self._clock() - run_start) * 1000.0
        )

    def _wait_lease_drained(self, run_id: str) -> None:
        deadline = self._clock() + self._config.lease_drain_timeout_s
        while self._clock() < deadline:
            if self._old.lease_holder(run_id) is None and \
                    self._new.lease_holder(run_id) is None:
                return
            time.sleep(self._config.drain_poll_interval_s)
        raise MigrationError(f"lease for {run_id!r} did not drain in time")

    # -- phase 3 ---------------------------------------------------------

    def retire_old_store(self) -> None:
        if self._router.phase.name != "NEW_AUTHORITATIVE":
            raise MigrationError("old store cannot be retired before cutover")
        for record in self._old.scan_runs():
            if not self._old.is_fenced(record.run_id):
                raise MigrationError(
                    f"unfenced run {record.run_id!r} blocks retirement"
                )
