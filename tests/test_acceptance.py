import unittest

from benchmarks.freeze_stress import run_stress


class AcceptanceTestCase(unittest.IsolatedAsyncioTestCase):
    async def test_five_hundred_freeze_resume_cycles_meet_slo(self) -> None:
        result = await run_stress(
            cycles=500,
            exiting_callback_delay=0.0002,
            healthy_callback_delay=0.0001,
            healthy_submit_interval=0.001,
        )

        self.assertTrue(result.passed, "\n".join(result.failures))
        self.assertEqual(result.cross_generation_callbacks, 0)
        self.assertEqual(result.delivery_rate, 1.0)
        self.assertEqual(result.rejected_during_freeze, 500)
        self.assertLessEqual(result.max_state_convergence_ms, 6_000.0)
        self.assertLessEqual(result.low_priority_max_delay_ms, 12_000.0)
        self.assertLessEqual(result.healthy_p99_ms, 140.0)
