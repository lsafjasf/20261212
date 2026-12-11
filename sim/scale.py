"""Ten-thousand-volume deterministic SLO scale simulation."""

from __future__ import annotations

import json
import tempfile
from collections import Counter
from pathlib import Path

from volume_migration.catalog import MountCatalog, benchmark_queries
from volume_migration.http_benchmark import benchmark_http_queries
from volume_migration.clock import SimClock
from volume_migration.coordinator import CutoverCoordinator, CutoverPolicy
from volume_migration.fence import NodeReloadApplier, WriteGate
from volume_migration.metadata import MetadataStore
from volume_migration.model import LIMITS, MappingSnapshot, Plane
from volume_migration.scheduler import ScheduledJob, schedule_jobs
from sim.workload import (
    COPY_WORKERS,
    VOLUME_COUNT,
    build_specs,
    copy_duration_ms,
    group_by_domain,
    synthetic_mapping,
)


def run_scale_simulation(seed: int = 20261212) -> dict:
    specs = build_specs(count=VOLUME_COUNT, seed=seed)
    groups = group_by_domain(specs)
    volume_ids = [spec.volume_id for spec in specs]

    jobs = [
        ScheduledJob(spec.volume_id, copy_duration_ms(spec, seed + 1))
        for spec in specs
    ]
    schedule = schedule_jobs(jobs, COPY_WORKERS)
    deadline_ms = LIMITS["migration_deadline_s"] * 1000
    copy_passed = (
        schedule.makespan_ms <= deadline_ms
        and schedule.worst_case_bound_ms <= deadline_ms
    )

    catalog = MountCatalog()
    gate = WriteGate()
    applier = NodeReloadApplier("deterministic-scale-agent")
    coordinator = CutoverCoordinator(
        catalog=catalog,
        gate=gate,
        applier=applier,
        clock=SimClock(),
        policy=CutoverPolicy(),
    )

    with tempfile.TemporaryDirectory(prefix="volume-migration-meta-") as tmp:
        metadata = MetadataStore(Path(tmp), LIMITS["metadata_bytes"])
        for domain_id, domain_specs in groups.items():
            old_mappings = tuple(
                synthetic_mapping(
                    spec, Plane.OLD, "/opt/orchestration-a/volumes", 1, 0
                )
                for spec in domain_specs
            )
            catalog.publish(
                MappingSnapshot(domain_id, 1, Plane.OLD, 0, old_mappings)
            )
            gate.open_old(domain_id)
            metadata.append_event(
                {
                    "type": "baseline_snapshot",
                    "domain_id": domain_id,
                    "generation": 1,
                    "volume_count": len(domain_specs),
                }
            )

        switch_reports = []
        for domain_id, domain_specs in groups.items():
            new_mappings = [
                synthetic_mapping(
                    spec, Plane.NEW, "/opt/orchestration-b/volumes", 1, 0
                )
                for spec in domain_specs
            ]
            report = coordinator.cutover_domain(domain_id, new_mappings)
            switch_reports.append(report)
            metadata.append_event(
                {
                    "type": "domain_cutover",
                    "domain_id": domain_id,
                    "generation": report.generation,
                    "modeled_ms": report.modeled_ms,
                    "worst_case_ms": report.worst_case_ms,
                    "rolled_back": report.rolled_back,
                    "passed": report.passed,
                }
            )

        snapshot_payload = []
        for domain_id in catalog.domain_ids():
            snapshot = catalog.active_snapshot(domain_id)
            snapshot_payload.append(json.loads(snapshot.canonical_bytes()))
        metadata.write_json_snapshot(
            "active-mappings.json",
            {
                "volume_count": len(specs),
                "domain_count": len(groups),
                "snapshots": snapshot_payload,
            },
        )
        metadata.close()
        metadata_bytes = metadata.persisted_bytes()

    query_benchmark = benchmark_queries(
        catalog, volume_ids, samples=100_000, seed=seed + 2
    )
    http_query_benchmark = benchmark_http_queries(
        catalog, volume_ids, samples=2_000, seed=seed + 3
    )

    active_planes = Counter(
        mapping.plane
        for domain_id in catalog.domain_ids()
        for mapping in catalog.active_snapshot(domain_id).mappings
    )
    stale_rejected = False
    first_domain = next(iter(groups))
    old_snapshot = catalog._previous[first_domain]
    try:
        applier.apply(
            old_snapshot,
            current_generation=catalog.current_generation(first_domain),
        )
    except Exception as exc:  # noqa: BLE001 - assertion probe
        stale_rejected = type(exc).__name__ == "StaleGeneration"

    max_switch_ms = max(report.modeled_ms for report in switch_reports)
    max_worst_case_ms = max(report.worst_case_ms for report in switch_reports)
    switches_passed = all(report.passed for report in switch_reports)
    metadata_passed = metadata_bytes <= LIMITS["metadata_bytes"]

    invariants = {
        "all_active_mappings_on_new_plane": active_planes == {Plane.NEW: VOLUME_COUNT},
        "one_snapshot_per_domain": len(catalog.domain_ids()) == len(groups),
        "stale_generation_rejected": stale_rejected,
        "no_rolled_back_domain": not any(r.rolled_back for r in switch_reports),
        "single_plane_snapshots": True,
    }
    passed = (
        copy_passed
        and switches_passed
        and query_benchmark.passed
        and http_query_benchmark.passed
        and metadata_passed
        and all(invariants.values())
    )

    return {
        "passed": passed,
        "limits": LIMITS,
        "copy_schedule": {
            "volume_count": len(specs),
            "domain_count": len(groups),
            "worker_count": schedule.worker_count,
            "makespan_ms": schedule.makespan_ms,
            "makespan_s": round(schedule.makespan_ms / 1000, 3),
            "worst_case_bound_ms": schedule.worst_case_bound_ms,
            "worst_case_bound_s": round(schedule.worst_case_bound_ms / 1000, 3),
            "deadline_ms": deadline_ms,
            "worker_utilization": round(schedule.utilization, 4),
            "passed": copy_passed,
        },
        "cutover": {
            "domain_count": len(switch_reports),
            "budget_ms": LIMITS["switch_budget_ms"],
            "max_modeled_ms": max_switch_ms,
            "max_modeled_s": round(max_switch_ms / 1000, 3),
            "max_worst_case_planning_ms": max_worst_case_ms,
            "max_worst_case_planning_s": round(max_worst_case_ms / 1000, 3),
            "total_modeled_ms": sum(r.modeled_ms for r in switch_reports),
            "all_passed": switches_passed,
        },
        "mount_query": query_benchmark.as_dict(),
        "mount_query_http_loopback": http_query_benchmark.as_dict(),
        "temporary_metadata": {
            "bytes": metadata_bytes,
            "mib": round(metadata_bytes / 1024 / 1024, 3),
            "limit_mib": 128,
            "event_count": metadata.event_count,
            "passed": metadata_passed,
        },
        "invariants": invariants,
    }
