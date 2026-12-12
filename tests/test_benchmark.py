import unittest

from memory_negotiation.benchmark import (
    SLO_CONVERGENCE_SECONDS,
    SLO_PAUSE_SECONDS,
    SLO_REJECTION_RATE,
    BenchmarkConfig,
    run_benchmark,
    run_request_acceptance,
    run_slo_scenarios,
)


class BenchmarkTests(unittest.TestCase):
    def test_smoke_acceptance_meets_all_gates(self) -> None:
        report = run_request_acceptance(
            BenchmarkConfig(requests=2000, profile="smoke", seed=20261212)
        )
        self.assertTrue(report["passed"], report)
        self.assertLess(report["rejection_rate"], SLO_REJECTION_RATE)
        self.assertEqual(report["lost_confirmed_tasks"], 0)
        self.assertEqual(report["hard_violations"], 0)
        self.assertLessEqual(report["max_convergence_seconds"], SLO_CONVERGENCE_SECONDS)
        self.assertLessEqual(report["max_pause_seconds"], SLO_PAUSE_SECONDS)
        self.assertEqual(report["valid_terminal_rejections"], 0)
        self.assertEqual(report["unresolved_pending"], 0)

    def test_deterministic_slo_scenarios(self) -> None:
        report = run_slo_scenarios()
        self.assertTrue(report["passed"], report)
        self.assertLessEqual(report["worst_convergence_seconds"], 5.0)
        self.assertEqual(report["max_pause_seconds"], 30.0)
        self.assertEqual(report["violations"], [])

    def test_end_to_end_smoke_report(self) -> None:
        report = run_benchmark(
            BenchmarkConfig(
                requests=2000,
                profile="smoke",
                seed=42,
                concurrency_threads=8,
                concurrency_iterations=20,
            )
        )
        self.assertTrue(report["passed"], report)
        self.assertTrue(report["acceptance"]["passed"])
        self.assertTrue(report["scenarios"]["passed"])
        self.assertTrue(report["concurrency"]["passed"], report["concurrency"])
        self.assertEqual(report["concurrency"]["error_count"], 0)
        self.assertEqual(report["concurrency"]["hard_violations"], 0)


if __name__ == "__main__":
    unittest.main()
