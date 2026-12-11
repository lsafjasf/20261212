"""Real filesystem 10k-volume correctness and overhead smoke scale."""

from __future__ import annotations

import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from volume_migration.catalog import MountCatalog, benchmark_queries
from volume_migration.checksums import digest_directory
from volume_migration.clock import SystemClock
from volume_migration.coordinator import CutoverCoordinator, CutoverPolicy
from volume_migration.errors import StaleGeneration, WriteGuardViolation
from volume_migration.fence import NodeReloadApplier, WriteGate
from volume_migration.model import MappingSnapshot, Plane
from volume_migration.storage import MigrationStorage
from sim.workload import (
    DOMAIN_COUNT,
    VOLUME_COUNT,
    build_specs,
    create_real_volume_tree,
    group_by_domain,
)


def _migrate_one(storage: MigrationStorage, spec):
    return storage.migrate_volume(spec, generation=2, fence_epoch=1)


def run_real_filesystem_scale(
    volume_count: int = VOLUME_COUNT,
    domain_count: int = DOMAIN_COUNT,
    workers: int = 24,
) -> dict:
    specs = build_specs(volume_count, domain_count)
    groups = group_by_domain(specs)
    volume_ids = [spec.volume_id for spec in specs]

    with tempfile.TemporaryDirectory(prefix="volume-migration-real-") as tmp:
        root = Path(tmp)
        old_root = root / "orchestration-a"
        new_root = root / "orchestration-b"

        started = time.perf_counter()
        create_real_volume_tree(old_root, specs)
        setup_s = time.perf_counter() - started

        storage = MigrationStorage(old_root, new_root)
        started = time.perf_counter()
        old_mappings = [storage.old_mapping(spec) for spec in specs]
        old_digest_s = time.perf_counter() - started

        catalog = MountCatalog()
        gate = WriteGate()
        applier = NodeReloadApplier("real-node-agent")
        policy = CutoverPolicy(
            fence_ms=1,
            tail_base_ms=1,
            tail_per_mapping_ms=0.0,
            publish_base_ms=1,
            publish_per_mapping_ms=0.0,
            reload_base_ms=1,
            reload_per_mapping_ms=0.0,
            fence_ack_ms=1,
            safety_factor=1.0,
        )
        coordinator = CutoverCoordinator(
            catalog=catalog,
            gate=gate,
            applier=applier,
            clock=SystemClock(),
            policy=policy,
        )

        for domain_id, domain_specs in groups.items():
            mappings = tuple(
                mapping
                for mapping in old_mappings
                if mapping.domain_id == domain_id
            )
            catalog.publish(
                MappingSnapshot(domain_id, 1, Plane.OLD, 0, mappings)
            )
            gate.open_old(domain_id)

        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=workers) as executor:
            new_mappings = list(
                executor.map(
                    lambda spec: _migrate_one(storage, spec),
                    specs,
                )
            )
        copy_verify_s = time.perf_counter() - started

        new_by_domain: dict[str, list] = {domain: [] for domain in groups}
        for mapping in new_mappings:
            new_by_domain[mapping.domain_id].append(mapping)

        started = time.perf_counter()
        reports = []
        for domain_id in groups:
            report = coordinator.cutover_domain(
                domain_id,
                new_by_domain[domain_id],
                verify_paths=True,
            )
            reports.append(report)
        cutover_wall_s = time.perf_counter() - started

        def audit(spec):
            mapping = catalog.query(spec.volume_id)
            digest = digest_directory(mapping.source_path)
            return (
                digest.digest == mapping.digest
                and digest.file_count == mapping.file_count
                and digest.total_bytes == mapping.size_bytes
                and mapping.plane is Plane.NEW
            )

        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=workers) as executor:
            audit_results = list(executor.map(audit, specs))
        post_audit_s = time.perf_counter() - started
        mismatches = sum(1 for ok in audit_results if not ok)

        new_write_accepted = 0
        old_write_rejected = 0
        for domain_id in groups:
            gate.authorize_write(domain_id, Plane.NEW)
            new_write_accepted += 1
            try:
                gate.authorize_write(domain_id, Plane.OLD)
            except WriteGuardViolation:
                old_write_rejected += 1

        first_domain = next(iter(groups))
        stale_probe = NodeReloadApplier("stale-generation-probe")
        stale_rejected = False
        try:
            stale_probe.apply(
                catalog._previous[first_domain],
                current_generation=catalog.current_generation(first_domain),
            )
        except StaleGeneration:
            stale_rejected = True

        query = benchmark_queries(catalog, volume_ids, samples=20_000, seed=99)
        tree_bytes = sum(
            path.stat().st_size
            for path in root.rglob("*")
            if path.is_file()
        )

    max_switch_wall_ms = max(report.wall_ms for report in reports)
    switches_passed = all(report.passed for report in reports)
    passed = (
        mismatches == 0
        and switches_passed
        and stale_rejected
        and old_write_rejected == len(groups)
        and new_write_accepted == len(groups)
        and query.passed
        and max_switch_wall_ms <= 9_000
    )
    return {
        "passed": passed,
        "volume_count": volume_count,
        "domain_count": len(groups),
        "workers": workers,
        "setup_tree_s": round(setup_s, 3),
        "old_digest_s": round(old_digest_s, 3),
        "copy_and_verify_wall_s": round(copy_verify_s, 3),
        "cutover_wall_s": round(cutover_wall_s, 3),
        "post_audit_s": round(post_audit_s, 3),
        "max_switch_wall_ms": round(max_switch_wall_ms, 3),
        "all_switches_passed": switches_passed,
        "post_audit_mismatches": mismatches,
        "stale_reload_rejected": stale_rejected,
        "old_write_rejected_domains": old_write_rejected,
        "new_write_accepted_domains": new_write_accepted,
        "query": query.as_dict(),
        "temporary_tree_bytes": tree_bytes,
    }
