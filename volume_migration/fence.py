"""Single-writer guard for a reload domain.

The production mechanism is an orchestration-store write fence plus mount
generation checks.  This reference guard models the same state transition and
counts every rejected cross-plane write.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from volume_migration.errors import WriteGuardViolation
from volume_migration.model import Plane


class FenceState(str, Enum):
    OPEN_OLD = "open_old"
    FENCED = "write_fenced"
    NEW_ONLY = "new_only"


@dataclass(slots=True)
class WriteGate:
    states: dict[str, FenceState] = field(default_factory=dict)
    accepted_old: int = 0
    accepted_new: int = 0
    blocked_during_fence: int = 0
    rejected_stale_plane: int = 0

    def open_old(self, domain_id: str) -> None:
        self.states[domain_id] = FenceState.OPEN_OLD

    def begin_fence(self, domain_id: str) -> None:
        self.states[domain_id] = FenceState.FENCED

    def commit_new(self, domain_id: str) -> None:
        self.states[domain_id] = FenceState.NEW_ONLY

    def rollback_old(self, domain_id: str) -> None:
        self.states[domain_id] = FenceState.OPEN_OLD

    def state(self, domain_id: str) -> FenceState:
        return self.states.get(domain_id, FenceState.OPEN_OLD)

    def authorize_write(self, domain_id: str, plane: Plane) -> None:
        state = self.state(domain_id)
        if state == FenceState.OPEN_OLD:
            if plane is Plane.OLD:
                self.accepted_old += 1
                return
            self.rejected_stale_plane += 1
            raise WriteGuardViolation(
                f"domain {domain_id} is still on OLD; NEW writes are not active"
            )
        if state == FenceState.FENCED:
            self.blocked_during_fence += 1
            raise WriteGuardViolation(
                f"domain {domain_id} is write-fenced during cutover"
            )
        if plane is Plane.NEW:
            self.accepted_new += 1
            return
        self.rejected_stale_plane += 1
        raise WriteGuardViolation(
            f"domain {domain_id} is on NEW; OLD writes are fenced"
        )


@dataclass(frozen=True, slots=True)
class ReloadReceipt:
    applier_id: str
    domain_id: str
    generation: int
    plane: Plane
    mapping_count: int
    snapshot_fingerprint: str
    applied_wall_ns: int


class NodeReloadApplier:
    """Validates and records one atomic node reload."""

    def __init__(self, applier_id: str = "node-agent-reference") -> None:
        self.applier_id = applier_id
        self.receipts: list[ReloadReceipt] = []
        self.fail_next = 0

    def apply(
        self,
        snapshot,
        current_generation: int,
        verify_paths: bool = False,
    ) -> ReloadReceipt:
        if snapshot.generation != current_generation:
            from volume_migration.errors import StaleGeneration

            raise StaleGeneration(
                f"refuse reload of generation {snapshot.generation}; "
                f"catalog current is {current_generation}"
            )
        if self.fail_next > 0:
            self.fail_next -= 1
            raise ConnectionError("simulated node agent reload failure")
        if verify_paths:
            from pathlib import Path

            for mapping in snapshot.mappings:
                if not Path(mapping.source_path).is_dir():
                    raise FileNotFoundError(
                        f"mount source missing: {mapping.source_path}"
                    )
        import time

        receipt = ReloadReceipt(
            applier_id=self.applier_id,
            domain_id=snapshot.domain_id,
            generation=snapshot.generation,
            plane=snapshot.plane,
            mapping_count=len(snapshot.mappings),
            snapshot_fingerprint=snapshot.fingerprint(),
            applied_wall_ns=time.perf_counter_ns(),
        )
        self.receipts.append(receipt)
        return receipt
