import tempfile
import unittest
from pathlib import Path

from volume_migration.catalog import MountCatalog
from volume_migration.coordinator import CutoverPolicy
from volume_migration.errors import BudgetExceeded, MappingError, MappingConflict
from volume_migration.metadata import MetadataStore
from volume_migration.model import MappingSnapshot, Plane, VolumeSpec
from volume_migration.scheduler import ScheduledJob, schedule_jobs
from sim.workload import build_specs, copy_duration_ms, synthetic_mapping


def make_spec(index: int, domain: str = "domain-000") -> VolumeSpec:
    return VolumeSpec(
        volume_id=f"vol-{index:08d}",
        domain_id=domain,
        container_id=f"container-{index // 2}",
        relative_path=f"{domain}/vol-{index:08d}",
        wave=0,
        size_bytes=1024,
        file_count=1,
    )


def make_snapshot(domain: str, generation: int, plane: Plane, count: int = 2):
    specs = [make_spec(index, domain) for index in range(count)]
    mappings = tuple(
        synthetic_mapping(spec, plane, f"/roots/{plane.value}", generation, 0)
        for spec in specs
    )
    return MappingSnapshot(domain, generation, plane, 0, mappings)


class SnapshotInvariantTests(unittest.TestCase):
    def test_snapshot_requires_one_plane(self):
        old = make_snapshot("d1", 1, Plane.OLD, 1).mappings[0]
        new = make_snapshot("d1", 2, Plane.NEW, 1).mappings[0]
        with self.assertRaises(MappingError):
            MappingSnapshot("d1", 2, Plane.NEW, 1, (old, new))

    def test_duplicate_volume_rejected(self):
        mapping = make_snapshot("d1", 1, Plane.OLD, 1).mappings[0]
        with self.assertRaises(MappingError):
            MappingSnapshot("d1", 1, Plane.OLD, 0, (mapping, mapping))

    def test_mapping_domain_must_match_snapshot(self):
        mapping = make_snapshot("other", 1, Plane.OLD, 1).mappings[0]
        with self.assertRaises(MappingError):
            MappingSnapshot("d1", 1, Plane.OLD, 0, (mapping,))


class CatalogCasTests(unittest.TestCase):
    def test_publish_cas_and_rollback(self):
        catalog = MountCatalog()
        old = make_snapshot("d1", 1, Plane.OLD)
        catalog.publish(old)
        self.assertIs(catalog.query("vol-00000000").plane, Plane.OLD)

        new = make_snapshot("d1", 2, Plane.NEW)
        catalog.publish(new, expected_generation=1)
        self.assertIs(catalog.query("vol-00000000").plane, Plane.NEW)
        self.assertEqual(catalog.query("vol-00000001").generation, 2)

        with self.assertRaises(MappingConflict):
            catalog.publish(
                make_snapshot("d1", 2, Plane.NEW), expected_generation=1
            )
        with self.assertRaises(MappingConflict):
            catalog.publish(make_snapshot("d1", 2, Plane.NEW))

        rolled_back = catalog.rollback_to_previous("d1")
        self.assertEqual(rolled_back.generation, 3)
        self.assertIs(rolled_back.plane, Plane.OLD)
        self.assertIs(catalog.query("vol-00000000").plane, Plane.OLD)
        self.assertEqual(catalog.query("vol-00000000").generation, 3)


class BudgetAndSchedulerTests(unittest.TestCase):
    def test_cutover_policy_has_9_second_margin(self):
        policy = CutoverPolicy()
        for count in (1, 100, 500):
            self.assertLessEqual(policy.worst_case_ms(count), 9_000)
        self.assertEqual(policy.worst_case_ms(100), 2_373)

    def test_ten_thousand_jobs_hard_bound_meets_8_minutes(self):
        specs = build_specs(10_000, 100)
        jobs = [
            ScheduledJob(spec.volume_id, copy_duration_ms(spec, 20261213))
            for spec in specs
        ]
        result = schedule_jobs(jobs, 24)
        self.assertEqual(len(result.finish_ms), 10_000)
        self.assertLessEqual(result.worst_case_bound_ms, 480_000)
        self.assertLessEqual(result.makespan_ms, 480_000)
        self.assertGreater(result.utilization, 0.9)

    def test_metadata_budget_is_enforced(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = MetadataStore(Path(tmp), limit_bytes=64)
            try:
                with self.assertRaises(BudgetExceeded):
                    store.append_event({"type": "x", "payload": "x" * 200})
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
