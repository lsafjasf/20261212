"""Per-run generation routing.

A run is *pinned* to exactly one store generation for its whole lifetime at
any point in time.  The pin only moves at a cutover boundary that sits on a
fully committed step, never in the middle of one.  Reads always go through
the router, so no caller can assemble state from two generations.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from enum import Enum
from typing import Dict, Optional

from .model import Generation, MigrationError, Route, RouteRegistry, RunRecord
from .store import CoordinatorStore


class Phase(Enum):
    DUAL_WRITE_BACKFILL = 1
    CUTOVER = 2
    NEW_AUTHORITATIVE = 3


@dataclass(frozen=True)
class Pin:
    generation: Generation
    run_version: int
    checksum: str
    epoch: int


class Router:
    def __init__(
        self,
        old_store: CoordinatorStore,
        new_store: CoordinatorStore,
        registry: RouteRegistry,
    ) -> None:
        self._stores = {
            Generation.OLD: old_store,
            Generation.NEW: new_store,
        }
        self._registry = registry
        self._lock = threading.RLock()
        self._pins: Dict[str, Pin] = {}
        self._phase = Phase.DUAL_WRITE_BACKFILL

    # -- phase / epoch ---------------------------------------------------

    @property
    def phase(self) -> Phase:
        with self._lock:
            return self._phase

    def begin_cutover(self) -> int:
        with self._lock:
            if self._phase != Phase.DUAL_WRITE_BACKFILL:
                raise MigrationError("cutover may only start once")
            self._phase = Phase.CUTOVER
            return self._registry.advance()

    def finish_cutover(self) -> int:
        with self._lock:
            if self._phase != Phase.CUTOVER:
                raise MigrationError("not in cutover phase")
            self._phase = Phase.NEW_AUTHORITATIVE
            return self._registry.advance()

    def current_epoch(self) -> int:
        return self._registry.current_epoch()

    def store_for(self, generation: Generation) -> CoordinatorStore:
        return self._stores[generation]

    # -- pins ------------------------------------------------------------

    def pin(
        self,
        run_id: str,
        generation: Generation,
        record: RunRecord,
        epoch: Optional[int] = None,
    ) -> Pin:
        with self._lock:
            pin = Pin(
                generation=generation,
                run_version=record.version,
                checksum=record.checksum(),
                epoch=epoch or self._registry.current_epoch(),
            )
            self._pins[run_id] = pin
            return pin

    def get_pin(self, run_id: str) -> Optional[Pin]:
        with self._lock:
            return self._pins.get(run_id)

    def admit_run(self, run_id: str, record: RunRecord) -> Pin:
        """Route a brand-new run. New runs go to NEW once cutover opened."""

        with self._lock:
            if run_id in self._pins:
                raise MigrationError(f"run {run_id!r} already admitted")
            generation = (
                Generation.NEW
                if self._phase in (Phase.CUTOVER, Phase.NEW_AUTHORITATIVE)
                else Generation.OLD
            )
            return self.pin(run_id, generation, record)

    def route(self, run_id: str) -> Route:
        with self._lock:
            pin = self._pins.get(run_id)
            if pin is None:
                # Unbackfilled legacy run: the old store remains authoritative
                # until the migrator publishes its pin.
                pin = Pin(
                    generation=Generation.OLD,
                    run_version=0,
                    checksum="",
                    epoch=self._registry.current_epoch(),
                )
                self._pins[run_id] = pin
            return Route(
                epoch=pin.epoch,
                generation=pin.generation,
                run_version=pin.run_version,
                checksum=pin.checksum,
            )

    def repin(
        self,
        run_id: str,
        record: RunRecord,
        epoch: int,
    ) -> Pin:
        """Move a pin OLD -> NEW. Only forward, only with a newer epoch."""

        with self._lock:
            current = self._pins.get(run_id)
            if current is None:
                raise MigrationError(f"run {run_id!r} has no pin to move")
            if current.generation != Generation.OLD:
                raise MigrationError(f"run {run_id!r} already on NEW")
            if epoch <= current.epoch:
                raise MigrationError("repin requires a newer epoch")
            moved = Pin(
                generation=Generation.NEW,
                run_version=record.version,
                checksum=record.checksum(),
                epoch=epoch,
            )
            self._pins[run_id] = moved
            return moved

    def pins_on(self, generation: Generation) -> int:
        with self._lock:
            return sum(
                1 for pin in self._pins.values()
                if pin.generation == generation
            )

    def purge_pins_with_prefix(self, prefix: str) -> int:
        with self._lock:
            victims = [
                run_id for run_id in self._pins
                if run_id.startswith(prefix)
            ]
            for run_id in victims:
                del self._pins[run_id]
            return len(victims)
