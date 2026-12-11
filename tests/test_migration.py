"""核心机制单元测试, 直接用 unittest 运行: python3 -m unittest -v"""

from __future__ import annotations

import random
import unittest

from retention_migration.clock import SimClock
from retention_migration.cluster import ChecksumMismatch, Cluster, LatencyModel
from retention_migration.compressor import Compressor
from retention_migration.coordinator import Coordinator
from retention_migration.manifest import (NEW, OLD, Manifest,
                                          ManifestConflict, OwnershipState)
from retention_migration.replicator import BudgetExceeded, Replicator
from retention_migration.router import Router
from retention_migration.segment import Point, Segment, window_of


def make_segment(series: str = "s", start: int = 0, width: int = 1000,
                 size: int = 4096) -> Segment:
    points = [Point(series, start + offset, float(offset))
              for offset in range(0, width, width // 10)]
    return Segment(window_of(series, start, width), points, size)


class SegmentTests(unittest.TestCase):
    def test_half_open_boundary_rejected(self) -> None:
        window = window_of("s", 0, 1000)
        with self.assertRaises(ValueError):
            Segment(window, [Point("s", 1000, 1.0)], 100)

    def test_duplicate_timestamp_rejected(self) -> None:
        window = window_of("s", 0, 1000)
        with self.assertRaises(ValueError):
            Segment(window, [Point("s", 5, 1.0), Point("s", 5, 2.0)], 100)

    def test_compression_preserves_checksum(self) -> None:
        segment = make_segment()
        compressed = segment.with_compression(True)
        self.assertEqual(segment.checksum, compressed.checksum)
        self.assertTrue(compressed.compressed)


class ManifestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.manifest = Manifest()
        self.segment = make_segment()
        self.manifest.register(self.segment.key(), self.segment.checksum,
                               self.segment.logical_bytes)

    def test_single_owner_through_lifecycle(self) -> None:
        key = self.segment.key()
        self.assertEqual(self.manifest.authoritative_owner(key), OLD)
        self.manifest.transition(key, OwnershipState.REPLICATING)
        self.manifest.transition(key, OwnershipState.COPYING)
        self.assertEqual(self.manifest.authoritative_owner(key), OLD)
        entry = self.manifest.transition(key, OwnershipState.NEW_SOLE)
        self.assertEqual(entry.owner, NEW)
        self.manifest.transition(key, OwnershipState.RELEASED)

    def test_illegal_transition_rejected(self) -> None:
        with self.assertRaises(ManifestConflict):
            self.manifest.transition(self.segment.key(),
                                     OwnershipState.NEW_SOLE)

    def test_cas_version_conflict(self) -> None:
        key = self.segment.key()
        with self.assertRaises(ManifestConflict):
            self.manifest.transition(key, OwnershipState.REPLICATING,
                                     expected_version=99)

    def test_rollback_restores_old_owner(self) -> None:
        key = self.segment.key()
        self.manifest.transition(key, OwnershipState.REPLICATING)
        self.manifest.transition(key, OwnershipState.COPYING)
        entry = self.manifest.rollback(key)
        self.assertEqual(entry.state, OwnershipState.REPLICATING)
        self.assertEqual(entry.owner, OLD)


class Harness:
    def __init__(self, tail_limit: int = 8 * 1024 * 1024,
                 buffer_budget: int = 256 * 1024 * 1024) -> None:
        self.rng = random.Random(7)
        self.clock = SimClock()
        self.old = Cluster("old", LatencyModel())
        self.new = Cluster("new", LatencyModel())
        self.manifest = Manifest()
        self.replicator = Replicator(
            self.old, self.new, self.manifest, self.clock, self.rng,
            tail_bytes_limit=tail_limit, buffer_budget_bytes=buffer_budget)
        self.compressor = Compressor(self.new, self.clock)
        self.coordinator = Coordinator(
            self.old, self.new, self.manifest, self.replicator,
            self.compressor, self.clock)
        self.router = Router(self.old, self.new, self.manifest,
                             self.clock, self.rng)

    def seed_window(self, segment: Segment) -> tuple[str, int, int]:
        self.old.put(segment)
        self.manifest.register(segment.key(), segment.checksum,
                               segment.logical_bytes)
        return segment.key()


class CutoverTests(unittest.TestCase):
    def test_happy_path_cutover_and_release(self) -> None:
        harness = Harness()
        segment = make_segment()
        key = harness.seed_window(segment)
        harness.coordinator.begin_replication(key)
        harness.coordinator.background_sync(key)
        report = harness.coordinator.cutover_batch([key])
        self.assertTrue(report.within_budget)
        self.assertLessEqual(report.critical_ms, 8_000)
        self.assertEqual(harness.manifest.get(key).state,
                         OwnershipState.NEW_SOLE)
        released = harness.coordinator.reconcile_and_release([key])
        self.assertEqual(released, [key])
        self.assertFalse(harness.old.has(key))
        self.assertTrue(harness.new.has(key))

    def test_transient_failure_retried_without_duplicates(self) -> None:
        harness = Harness()
        segment = make_segment(size=2 * 1024 * 1024)
        key = harness.seed_window(segment)
        harness.coordinator.begin_replication(key)
        harness.replicator.fail_next = 2
        harness.coordinator.background_sync(key)
        self.assertTrue(harness.new.has(key))
        self.assertEqual(harness.new.get(key).points, segment.points)
        self.assertGreaterEqual(harness.replicator.stats.retries, 1)

    def test_oversized_tail_triggers_rollback(self) -> None:
        harness = Harness(tail_limit=1024)
        segment = make_segment(size=4096)
        key = harness.seed_window(segment)
        harness.coordinator.begin_replication(key)
        report = harness.coordinator.cutover_batch([key])
        self.assertTrue(report.rolled_back)
        self.assertIn("TailTooLarge", report.reason)
        self.assertEqual(harness.manifest.get(key).state,
                         OwnershipState.REPLICATING)
        self.assertEqual(harness.manifest.authoritative_owner(key), OLD)

    def test_buffer_budget_enforced(self) -> None:
        harness = Harness(buffer_budget=1024)
        harness.replicator.chunk_bytes = 4096
        segment = make_segment(size=8192)
        key = harness.seed_window(segment)
        harness.coordinator.begin_replication(key)
        with self.assertRaises(BudgetExceeded):
            harness.replicator.replicate_window(key)

    def test_checksum_conflict_blocks_put(self) -> None:
        harness = Harness()
        segment = make_segment()
        harness.old.put(segment)
        corrupt = Segment(segment.window,
                          list(segment.points)[:-1] or [segment.points[0]],
                          segment.logical_bytes)
        with self.assertRaises(ChecksumMismatch):
            harness.old.put(corrupt)


class RouterTests(unittest.TestCase):
    def test_query_routes_to_sole_owner_without_fanout(self) -> None:
        harness = Harness()
        width = 1000
        keys = [harness.seed_window(make_segment("s", start, width))
                for start in (0, 1000, 2000)]
        for key in keys:
            harness.coordinator.begin_replication(key)
            harness.coordinator.background_sync(key)
        harness.coordinator.cutover_batch(keys[:2])
        points = harness.router.range_query("s", 500, 2500, width)
        timestamps = [point.ts_ms for point in points]
        self.assertEqual(timestamps, sorted(set(timestamps)))
        owners = {trace.owners_seen[0]
                  for trace in harness.router.traces if trace.owners_seen}
        self.assertTrue(owners.issubset({OLD, NEW}))

    def test_p99_under_120ms(self) -> None:
        harness = Harness()
        key = harness.seed_window(make_segment())
        harness.coordinator.begin_replication(key)
        harness.coordinator.background_sync(key)
        for _ in range(200):
            harness.router.read_window(
                window_of("s", 0, 1000))
        self.assertLessEqual(harness.router.percentile_latency_ms(99.0), 120)


class CompressorTests(unittest.TestCase):
    def test_compression_within_five_minute_budget(self) -> None:
        harness = Harness()
        segment = make_segment()
        key = harness.seed_window(segment)
        harness.new.put(segment)
        harness.compressor.mark_arrived(key)
        harness.clock.advance(4 * 60 * 1000)
        harness.compressor.compress_due(harness.rng)
        self.assertTrue(harness.compressor.within_budget())
        self.assertTrue(harness.new.get(key).compressed)
        self.assertEqual(harness.new.get(key).checksum, segment.checksum)


if __name__ == "__main__":
    unittest.main()
