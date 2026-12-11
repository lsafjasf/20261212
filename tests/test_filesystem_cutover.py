import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from volume_migration.catalog import MountCatalog
from volume_migration.checksums import digest_directory
from volume_migration.clock import SimClock
from volume_migration.coordinator import CutoverCoordinator
from volume_migration.errors import (
    ChecksumMismatch,
    StaleGeneration,
    WriteGuardViolation,
)
from volume_migration.fence import NodeReloadApplier, WriteGate
from volume_migration.model import MappingSnapshot, Plane
from volume_migration.storage import MigrationStorage
from sim.workload import build_specs, create_real_volume_tree, group_by_domain


class FilesystemCutoverTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.root = Path(self.temp_dir.name)

    def build_environment(self, count=4, domain_count=1):
        specs = build_specs(count=count, domain_count=domain_count, seed=42)
        old_root = self.root / "orchestration-a"
        new_root = self.root / "orchestration-b"
        create_real_volume_tree(old_root, specs, seed=43)
        storage = MigrationStorage(old_root, new_root)
        old_mappings = [storage.old_mapping(spec) for spec in specs]

        catalog = MountCatalog()
        gate = WriteGate()
        applier = NodeReloadApplier("test-node-agent")
        coordinator = CutoverCoordinator(
            catalog=catalog,
            gate=gate,
            applier=applier,
            clock=SimClock(),
        )
        groups = group_by_domain(specs)
        old_snapshots = {}
        for domain_id, domain_specs in groups.items():
            mappings = tuple(
                mapping
                for mapping in old_mappings
                if mapping.domain_id == domain_id
            )
            snapshot = MappingSnapshot(
                domain_id, 1, Plane.OLD, 0, mappings
            )
            catalog.publish(snapshot)
            gate.open_old(domain_id)
            old_snapshots[domain_id] = snapshot

        new_mappings_by_domain = {domain_id: [] for domain_id in groups}
        for spec in specs:
            mapping = storage.migrate_volume(spec, generation=2, fence_epoch=1)
            new_mappings_by_domain[mapping.domain_id].append(mapping)

        domain_id = next(iter(groups))
        return SimpleNamespace(
            specs=specs,
            groups=groups,
            storage=storage,
            catalog=catalog,
            gate=gate,
            applier=applier,
            coordinator=coordinator,
            old_snapshots=old_snapshots,
            new_mappings_by_domain=new_mappings_by_domain,
            domain_id=domain_id,
        )

    def test_successful_cutover_has_one_plane_and_no_stale_mount(self):
        env = self.build_environment(count=6, domain_count=2)
        domain_id = "domain-000"
        other_domain = "domain-001"

        env.gate.authorize_write(domain_id, Plane.OLD)
        with self.assertRaises(WriteGuardViolation):
            env.gate.authorize_write(domain_id, Plane.NEW)

        report = env.coordinator.cutover_domain(
            domain_id,
            env.new_mappings_by_domain[domain_id],
            verify_paths=True,
        )
        self.assertTrue(report.passed)
        self.assertFalse(report.rolled_back)
        self.assertLessEqual(report.modeled_ms, 9_000)
        self.assertEqual(report.generation, 2)
        self.assertEqual(len(report.receipts), 1)
        self.assertIs(report.receipts[0].plane, Plane.NEW)

        for spec in env.groups[domain_id]:
            mapping = env.catalog.query(spec.volume_id)
            self.assertIs(mapping.plane, Plane.NEW)
            self.assertEqual(mapping.generation, 2)
            self.assertTrue(Path(mapping.source_path).is_dir())
            digest = digest_directory(mapping.source_path)
            self.assertEqual(digest.digest, mapping.digest)
            self.assertEqual(digest.file_count, mapping.file_count)

        env.gate.authorize_write(domain_id, Plane.NEW)
        with self.assertRaises(WriteGuardViolation):
            env.gate.authorize_write(domain_id, Plane.OLD)

        stale_applier = NodeReloadApplier("stale-agent")
        with self.assertRaises(StaleGeneration):
            stale_applier.apply(
                env.old_snapshots[domain_id],
                current_generation=env.catalog.current_generation(domain_id),
                verify_paths=True,
            )
        self.assertEqual(stale_applier.receipts, [])

        other_mapping = env.catalog.query(
            env.groups[other_domain][0].volume_id
        )
        self.assertIs(other_mapping.plane, Plane.OLD)
        self.assertEqual(env.catalog.current_generation(other_domain), 1)

    def test_tail_sync_failure_rolls_back_before_publication(self):
        env = self.build_environment()

        def failing_tail_sync(_domain_id):
            raise ChecksumMismatch("final tail checksum mismatch")

        report = env.coordinator.cutover_domain(
            env.domain_id,
            env.new_mappings_by_domain[env.domain_id],
            tail_sync=failing_tail_sync,
            verify_paths=True,
        )
        self.assertTrue(report.rolled_back)
        self.assertIn("ChecksumMismatch", report.reason)
        self.assertEqual(env.catalog.current_generation(env.domain_id), 1)
        mapping = env.catalog.query(env.specs[0].volume_id)
        self.assertIs(mapping.plane, Plane.OLD)
        env.gate.authorize_write(env.domain_id, Plane.OLD)
        with self.assertRaises(WriteGuardViolation):
            env.gate.authorize_write(env.domain_id, Plane.NEW)

    def test_reload_failure_compensates_catalog_to_old_plane(self):
        env = self.build_environment()
        env.applier.fail_next = 1

        report = env.coordinator.cutover_domain(
            env.domain_id,
            env.new_mappings_by_domain[env.domain_id],
            verify_paths=True,
        )
        self.assertTrue(report.rolled_back)
        self.assertIn("ConnectionError", report.reason)
        self.assertEqual(env.catalog.current_generation(env.domain_id), 3)
        mapping = env.catalog.query(env.specs[0].volume_id)
        self.assertIs(mapping.plane, Plane.OLD)
        env.gate.authorize_write(env.domain_id, Plane.OLD)

    def test_digest_detects_content_change(self):
        volume = self.root / "changed-volume"
        volume.mkdir()
        target = volume / "data.bin"
        target.write_bytes(b"before")
        before = digest_directory(volume)
        target.write_bytes(b"after-different-bytes")
        after = digest_directory(volume)
        self.assertNotEqual(before.digest, after.digest)
        self.assertEqual(before.file_count, after.file_count)
        self.assertNotEqual(before.total_bytes, after.total_bytes)


if __name__ == "__main__":
    unittest.main()
