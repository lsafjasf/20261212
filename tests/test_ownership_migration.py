import unittest

from sim.ownership_migration import (
    STATE_NEW,
    STATE_OLD,
    Batch,
    MigrationConfig,
    OwnershipRegistry,
    bandwidth_report,
    build_batches,
    simulate,
    simulate_abort_and_retry,
    worst_case_makespan_seconds,
)


class ScheduleTest(unittest.TestCase):
    def test_million_partition_batches_and_worst_case_deadline(self) -> None:
        config = MigrationConfig()
        batches = build_batches(config)

        self.assertEqual(len(batches), 3907)
        self.assertEqual(batches[0].start, 0)
        self.assertEqual(batches[0].end, 256)
        self.assertEqual(batches[-1].end, 1_000_000)
        self.assertEqual(worst_case_makespan_seconds(config, len(batches)), 648.0)

    def test_required_rate_is_below_planned_rate(self) -> None:
        config = MigrationConfig()
        required = config.partitions / 720
        planned = config.lanes * config.batch_size / config.hard_cutover_seconds
        self.assertGreater(planned, required)


class BandwidthTest(unittest.TestCase):
    def test_optimized_bandwidth_is_within_55_percent(self) -> None:
        report = bandwidth_report(MigrationConfig())
        self.assertLessEqual(report["ratio"], 0.55)
        self.assertAlmostEqual(report["ratio"], 1180 / 2400, places=6)
        self.assertTrue(report["passed"])


class OwnershipRegistryTest(unittest.TestCase):
    def test_commit_advances_epoch_and_rejects_stale_token(self) -> None:
        registry = OwnershipRegistry(512)
        batch = Batch(index=0, start=0, end=256)

        registry.begin_fence(batch)
        self.assertEqual(registry.state[0], 1)

        registry.commit_new_authority(batch)
        self.assertEqual(registry.state[0], STATE_NEW)
        self.assertEqual(registry.epoch[0], 1)

        self.assertFalse(registry.write(0, token_epoch=0))
        self.assertEqual(registry.stale_writes_rejected, 1)
        self.assertTrue(registry.write(0, token_epoch=1))
        self.assertEqual(registry.valid_writes_accepted, 1)

    def test_abort_returns_partition_to_old_authority(self) -> None:
        registry = OwnershipRegistry(128)
        batch = Batch(index=3, start=64, end=128)

        registry.begin_fence(batch)
        registry.abort_fence(batch)

        self.assertEqual(registry.state[64], STATE_OLD)
        self.assertEqual(registry.epoch[64], 0)
        self.assertEqual(registry.violations, [])

    def test_double_commit_is_reported_as_violation(self) -> None:
        registry = OwnershipRegistry(4)
        batch = Batch(index=0, start=0, end=4)
        registry.begin_fence(batch)
        registry.commit_new_authority(batch)
        registry.commit_new_authority(batch)

        self.assertTrue(registry.violations)


class EndToEndSimulationTest(unittest.TestCase):
    def test_full_million_partition_simulation_passes_slos(self) -> None:
        report = simulate(MigrationConfig())

        self.assertTrue(report["passed"], msg=report["checks"])
        self.assertLessEqual(report["simulated_makespan_seconds"], 720)
        self.assertLessEqual(report["max_cutover_seconds"], 9)
        self.assertLessEqual(report["heartbeat"]["p99_ms"], 120)
        self.assertLessEqual(report["bandwidth"]["ratio"], 0.55)
        self.assertEqual(report["registry"]["state_violations"], 0)
        self.assertEqual(report["registry"]["stale_writes_rejected"], 1_000_000)
        self.assertEqual(report["registry"]["new_authority_partitions"], 1_000_000)

    def test_abort_and_retry_scenario_recovers(self) -> None:
        report = simulate_abort_and_retry()
        self.assertTrue(report["passed"], msg=report)
        self.assertEqual(report["state_violations"], 0)
        self.assertEqual(report["new_authority_partitions"], 1024)


if __name__ == "__main__":
    unittest.main()
