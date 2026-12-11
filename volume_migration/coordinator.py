"""Atomic per-domain cutover coordinator with a hard 9 second budget."""

from __future__ import annotations

import time
from dataclasses import dataclass, field, replace

from volume_migration.catalog import MountCatalog
from volume_migration.clock import Clock, SimClock
from volume_migration.errors import BudgetExceeded
from volume_migration.fence import NodeReloadApplier, ReloadReceipt, WriteGate
from volume_migration.model import MappingSnapshot, MountMapping, Plane


@dataclass(frozen=True, slots=True)
class CutoverPolicy:
    budget_ms: int = 9_000
    fence_ms: int = 300
    tail_base_ms: int = 120
    tail_per_mapping_ms: float = 0.55
    publish_base_ms: int = 45
    publish_per_mapping_ms: float = 0.025
    reload_base_ms: int = 420
    reload_per_mapping_ms: float = 1.15
    fence_ack_ms: int = 260
    safety_factor: float = 1.8

    def tail_ms(self, mapping_count: int) -> int:
        return self.tail_base_ms + int(
            mapping_count * self.tail_per_mapping_ms + 0.999
        )

    def publish_ms(self, mapping_count: int) -> int:
        return self.publish_base_ms + int(
            mapping_count * self.publish_per_mapping_ms + 0.999
        )

    def reload_ms(self, mapping_count: int) -> int:
        return self.reload_base_ms + int(
            mapping_count * self.reload_per_mapping_ms + 0.999
        )

    def planned_ms(self, mapping_count: int) -> int:
        return (
            self.fence_ms
            + self.tail_ms(mapping_count)
            + self.publish_ms(mapping_count)
            + self.reload_ms(mapping_count)
            + self.fence_ack_ms
        )

    def worst_case_ms(self, mapping_count: int) -> int:
        return int(self.planned_ms(mapping_count) * self.safety_factor + 0.999)


@dataclass(slots=True)
class SwitchReport:
    domain_id: str
    generation: int
    fence_epoch: int
    mapping_count: int
    modeled_ms: int = 0
    wall_ms: float = 0.0
    planned_ms: int = 0
    worst_case_ms: int = 0
    phases: dict[str, int] = field(default_factory=dict)
    receipts: list[ReloadReceipt] = field(default_factory=list)
    rolled_back: bool = False
    reason: str = ""

    @property
    def passed(self) -> bool:
        return (
            not self.rolled_back
            and self.modeled_ms <= 9_000
            and self.worst_case_ms <= 9_000
        )


class CutoverCoordinator:
    def __init__(
        self,
        catalog: MountCatalog,
        gate: WriteGate | None = None,
        applier: NodeReloadApplier | None = None,
        clock: Clock | None = None,
        policy: CutoverPolicy | None = None,
    ) -> None:
        self.catalog = catalog
        self.gate = gate or WriteGate()
        self.applier = applier or NodeReloadApplier()
        self.clock = clock or SimClock()
        self.policy = policy or CutoverPolicy()
        self._fence_epoch = 0

    def _check_budget(self, started_ms: int) -> None:
        elapsed = self.clock.since(started_ms)
        if elapsed > self.policy.budget_ms:
            raise BudgetExceeded(
                f"cutover exceeded {self.policy.budget_ms} ms: {elapsed} ms"
            )

    def cutover_domain(
        self,
        domain_id: str,
        new_mappings: list[MountMapping] | tuple[MountMapping, ...],
        tail_sync=None,
        verify_paths: bool = False,
    ) -> SwitchReport:
        current = self.catalog.active_snapshot(domain_id)
        next_generation = current.generation + 1
        self._fence_epoch += 1
        fence_epoch = self._fence_epoch
        mappings = tuple(
            replace(
                mapping,
                generation=next_generation,
                fence_epoch=fence_epoch,
            )
            for mapping in new_mappings
        )
        mapping_count = len(mappings)
        policy = self.policy
        worst_case = policy.worst_case_ms(mapping_count)
        if worst_case > policy.budget_ms:
            raise BudgetExceeded(
                f"domain {domain_id} with {mapping_count} mappings has "
                f"worst-case {worst_case} ms > {policy.budget_ms} ms"
            )

        report = SwitchReport(
            domain_id=domain_id,
            generation=next_generation,
            fence_epoch=fence_epoch,
            mapping_count=mapping_count,
            planned_ms=policy.planned_ms(mapping_count),
            worst_case_ms=worst_case,
        )
        started = self.clock.now_ms()
        wall_start = time.perf_counter_ns()
        published = False
        snapshot: MappingSnapshot | None = None

        try:
            phase_start = self.clock.now_ms()
            self.gate.begin_fence(domain_id)
            self.clock.advance(policy.fence_ms)
            report.phases["write_fence"] = self.clock.since(phase_start)
            self._check_budget(started)

            phase_start = self.clock.now_ms()
            if tail_sync is not None:
                tail_sync(domain_id)
            self.clock.advance(policy.tail_ms(mapping_count))
            report.phases["tail_catchup_verify"] = self.clock.since(phase_start)
            self._check_budget(started)

            snapshot = MappingSnapshot(
                domain_id=domain_id,
                generation=next_generation,
                plane=Plane.NEW,
                fence_epoch=fence_epoch,
                mappings=mappings,
            )
            phase_start = self.clock.now_ms()
            self.catalog.publish(snapshot, expected_generation=current.generation)
            published = True
            self.clock.advance(policy.publish_ms(mapping_count))
            report.phases["atomic_publish"] = self.clock.since(phase_start)
            self._check_budget(started)

            phase_start = self.clock.now_ms()
            receipt = self.applier.apply(
                snapshot,
                current_generation=next_generation,
                verify_paths=verify_paths,
            )
            report.receipts.append(receipt)
            self.clock.advance(policy.reload_ms(mapping_count))
            report.phases["node_reload"] = self.clock.since(phase_start)
            self._check_budget(started)

            self.gate.commit_new(domain_id)
            phase_start = self.clock.now_ms()
            self.clock.advance(policy.fence_ack_ms)
            report.phases["fence_ack"] = self.clock.since(phase_start)
            self._check_budget(started)
        except Exception as exc:
            report.rolled_back = True
            report.reason = f"{type(exc).__name__}: {exc}"
            if published and snapshot is not None:
                self.catalog.rollback_to_previous(domain_id)
            self.gate.rollback_old(domain_id)
        finally:
            report.modeled_ms = self.clock.since(started)
            report.wall_ms = (
                time.perf_counter_ns() - wall_start
            ) / 1_000_000.0
        return report
