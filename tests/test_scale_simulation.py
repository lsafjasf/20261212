import json
import unittest

from sim.scale import run_scale_simulation


class ScaleSimulationTests(unittest.TestCase):
    def test_ten_thousand_volumes_meet_all_slos(self):
        report = run_scale_simulation()
        if not report["passed"]:
            self.fail(json.dumps(report, ensure_ascii=False, indent=2))

        schedule = report["copy_schedule"]
        self.assertEqual(schedule["volume_count"], 10_000)
        self.assertLessEqual(schedule["makespan_ms"], 480_000)
        self.assertLessEqual(schedule["worst_case_bound_ms"], 480_000)

        cutover = report["cutover"]
        self.assertEqual(cutover["domain_count"], 100)
        self.assertLessEqual(cutover["max_modeled_ms"], 9_000)
        self.assertLessEqual(cutover["max_worst_case_planning_ms"], 9_000)
        self.assertTrue(cutover["all_passed"])

        query = report["mount_query"]
        self.assertLessEqual(query["p99_ms"], 80.0)
        self.assertTrue(query["passed"])

        metadata = report["temporary_metadata"]
        self.assertLessEqual(metadata["bytes"], 128 * 1024 * 1024)
        self.assertTrue(metadata["passed"])

        for invariant, ok in report["invariants"].items():
            self.assertTrue(ok, msg=invariant)


if __name__ == "__main__":
    unittest.main()
