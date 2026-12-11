"""Atomic per-domain mapping catalog and latency measurement."""

from __future__ import annotations

import random
import time
from dataclasses import dataclass

from volume_migration.errors import MappingConflict, MountNotFound, StaleGeneration
from volume_migration.model import MappingSnapshot, MountMapping


class MountCatalog:
    """In-memory active catalog with one immutable snapshot per domain.

    The production implementation backs this object with a strongly consistent
    metadata store plus node-local watch cache.  A query first resolves the
    immutable domain snapshot and only then looks up the volume, so a concurrent
    publish can never return half-old/half-new mappings.
    """

    def __init__(self) -> None:
        self._volume_domains: dict[str, str] = {}
        self._active: dict[str, MappingSnapshot] = {}
        self._previous: dict[str, MappingSnapshot] = {}

    def register_volume(self, volume_id: str, domain_id: str) -> None:
        existing = self._volume_domains.get(volume_id)
        if existing is not None and existing != domain_id:
            raise MappingConflict(
                f"volume {volume_id} moved from {existing} to {domain_id}"
            )
        self._volume_domains[volume_id] = domain_id

    def register_snapshot_volumes(self, snapshot: MappingSnapshot) -> None:
        for mapping in snapshot.mappings:
            self.register_volume(mapping.volume_id, snapshot.domain_id)

    def active_snapshot(self, domain_id: str) -> MappingSnapshot:
        try:
            return self._active[domain_id]
        except KeyError as exc:
            raise MountNotFound(f"no active snapshot for domain {domain_id}") from exc

    def current_generation(self, domain_id: str) -> int:
        return self.active_snapshot(domain_id).generation

    def publish(
        self,
        snapshot: MappingSnapshot,
        expected_generation: int | None = None,
    ) -> MappingSnapshot:
        current = self._active.get(snapshot.domain_id)
        if expected_generation is not None:
            current_generation = current.generation if current else 0
            if current_generation != expected_generation:
                raise MappingConflict(
                    f"CAS failed for {snapshot.domain_id}: expected "
                    f"{expected_generation}, current {current_generation}"
                )
        if current is not None and snapshot.generation <= current.generation:
            raise MappingConflict(
                f"generation {snapshot.generation} is not newer than "
                f"{current.generation} for {snapshot.domain_id}"
            )
        self._previous[snapshot.domain_id] = current
        self._active[snapshot.domain_id] = snapshot
        self.register_snapshot_volumes(snapshot)
        return snapshot

    def rollback_to_previous(self, domain_id: str) -> MappingSnapshot:
        current = self.active_snapshot(domain_id)
        previous = self._previous.get(domain_id)
        if previous is None:
            raise MappingConflict(f"no previous snapshot for {domain_id}")
        rolled_back = MappingSnapshot(
            domain_id=domain_id,
            generation=current.generation + 1,
            plane=previous.plane,
            fence_epoch=previous.fence_epoch,
            mappings=tuple(
                MountMapping(
                    volume_id=m.volume_id,
                    domain_id=m.domain_id,
                    container_id=m.container_id,
                    plane=m.plane,
                    store_root=m.store_root,
                    relative_path=m.relative_path,
                    mount_target=m.mount_target,
                    generation=current.generation + 1,
                    fence_epoch=m.fence_epoch,
                    digest=m.digest,
                    file_count=m.file_count,
                    size_bytes=m.size_bytes,
                )
                for m in previous.mappings
            ),
        )
        self._previous[domain_id] = current
        self._active[domain_id] = rolled_back
        self.register_snapshot_volumes(rolled_back)
        return rolled_back

    def query(self, volume_id: str) -> MountMapping:
        try:
            domain_id = self._volume_domains[volume_id]
        except KeyError as exc:
            raise MountNotFound(volume_id) from exc
        return self.active_snapshot(domain_id).mapping(volume_id)

    def query_with_generation(
        self, volume_id: str, expected_generation: int
    ) -> MountMapping:
        mapping = self.query(volume_id)
        if mapping.generation != expected_generation:
            raise StaleGeneration(
                f"volume {volume_id}: expected {expected_generation}, "
                f"active {mapping.generation}"
            )
        return mapping

    def domain_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._active))


@dataclass(frozen=True, slots=True)
class QueryBenchmark:
    samples: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float
    passed: bool

    def as_dict(self) -> dict[str, float | int | bool]:
        return {
            "samples": self.samples,
            "p50_ms": round(self.p50_ms, 6),
            "p95_ms": round(self.p95_ms, 6),
            "p99_ms": round(self.p99_ms, 6),
            "max_ms": round(self.max_ms, 6),
            "limit_p99_ms": 80.0,
            "passed": self.passed,
        }


def percentile(sorted_values: list[float], ratio: float) -> float:
    if not sorted_values:
        return 0.0
    index = min(
        len(sorted_values) - 1,
        max(0, int(round(ratio * (len(sorted_values) - 1)))),
    )
    return sorted_values[index]


def benchmark_queries(
    catalog: MountCatalog,
    volume_ids: list[str] | tuple[str, ...],
    samples: int = 100_000,
    seed: int = 20261212,
) -> QueryBenchmark:
    if not volume_ids:
        raise ValueError("volume_ids is empty")
    rng = random.Random(seed)
    latencies_ms: list[float] = []
    append = latencies_ms.append
    for _ in range(samples):
        volume_id = rng.choice(volume_ids)
        started = time.perf_counter_ns()
        catalog.query(volume_id)
        append((time.perf_counter_ns() - started) / 1_000_000.0)
    latencies_ms.sort()
    p99 = percentile(latencies_ms, 0.99)
    return QueryBenchmark(
        samples=samples,
        p50_ms=percentile(latencies_ms, 0.50),
        p95_ms=percentile(latencies_ms, 0.95),
        p99_ms=p99,
        max_ms=latencies_ms[-1],
        passed=p99 <= 80.0,
    )
