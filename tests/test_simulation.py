import unittest

from adaptive_index import PriorityConfig, Workload, simulate


class SimulationAcceptanceTests(unittest.TestCase):
    def test_balanced_load_meets_all_constraints(self) -> None:
        result = simulate(
            PriorityConfig(),
            Workload(
                duration_s=120,
                foreground_rate=350,
                initial_index_backlog=900_000,
            ),
        )

        self.assertLessEqual(result.write_p99_ms, 120.0)
        self.assertGreaterEqual(result.index_ratio_of_baseline, 0.60)
        self.assertLessEqual(result.max_backlog, 1_000_000)
        self.assertLessEqual(result.max_index_pause_s, 300.0)
        self.assertGreater(result.mode_seconds.get("write-protect", 0.0), 0.0)

    def test_backlog_never_exceeds_cap(self) -> None:
        config = PriorityConfig()
        result = simulate(
            config,
            Workload(
                duration_s=2,
                foreground_rate=0,
                initial_index_backlog=1_500_000,
                index_arrival_rate=5_000,
            ),
        )

        self.assertEqual(result.max_backlog, config.backlog_limit)
        self.assertGreater(result.index_rejected, 0)

    def test_anti_starvation_breaks_sustained_pause(self) -> None:
        result = simulate(
            PriorityConfig(),
            Workload(
                duration_s=650,
                foreground_rate=500,
                initial_index_backlog=500_000,
            ),
        )

        self.assertLessEqual(result.max_index_pause_s, 300.0)
        self.assertGreater(
            result.mode_seconds.get("anti-starvation", 0.0), 0.0
        )
        self.assertLess(result.remaining_backlog, result.initial_backlog)

    def test_simulation_is_seeded_and_deterministic(self) -> None:
        workload = Workload(
            duration_s=30,
            foreground_rate=350,
            initial_index_backlog=100_000,
            seed=19,
        )

        self.assertEqual(
            simulate(PriorityConfig(), workload),
            simulate(PriorityConfig(), workload),
        )


if __name__ == "__main__":
    unittest.main()
