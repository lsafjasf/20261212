import unittest

from adaptive_index import PriorityConfig
from adaptive_index.policy import AdaptivePriorityController


class PriorityConfigTests(unittest.TestCase):
    def test_derives_sixty_percent_index_floor(self) -> None:
        config = PriorityConfig()

        self.assertEqual(config.index_rate_floor, 360.0)
        self.assertAlmostEqual(config.index_share_floor, 0.18)

    def test_rejects_invalid_envelope(self) -> None:
        with self.assertRaises(ValueError):
            PriorityConfig(backlog_limit=0)
        with self.assertRaises(ValueError):
            PriorityConfig(max_index_pause_s=0)


class AdaptivePriorityControllerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = PriorityConfig()
        self.controller = AdaptivePriorityController(self.config)

    def test_latency_guard_borrows_all_index_capacity(self) -> None:
        self.controller.observe_write(110.0, 0.0)
        decision = self.controller.decide(0.0, backlog=800_000)

        self.assertEqual(decision.mode, "write-protect")
        self.assertEqual(decision.index_share, 0.0)

    def test_anti_starvation_starts_at_pause_ceiling(self) -> None:
        self.controller.observe_write(110.0, 0.0)
        self.assertEqual(
            self.controller.decide(0.0, backlog=800_000).mode,
            "write-protect",
        )

        self.controller.observe_write(110.0, 300.0)
        decision = self.controller.decide(300.0, backlog=800_000)

        self.assertEqual(decision.mode, "anti-starvation")
        self.assertGreaterEqual(decision.index_share, 0.5)

    def test_normal_mode_never_drops_below_index_floor(self) -> None:
        decision = self.controller.decide(0.0, backlog=100)

        self.assertEqual(decision.mode, "steady")
        self.assertAlmostEqual(
            decision.index_share, self.config.index_share_floor
        )

    def test_large_backlog_increases_catchup_share(self) -> None:
        low = self.controller.decide(0.0, backlog=100)
        high = self.controller.decide(1.0, backlog=950_000)

        self.assertEqual(high.mode, "catch-up")
        self.assertGreater(high.index_share, low.index_share)
        self.assertLessEqual(
            high.index_share, self.config.catchup_share_cap
        )

    def test_latency_guard_releases_after_window(self) -> None:
        self.controller.observe_write(110.0, 0.0)
        self.controller.decide(0.0, backlog=800_000)

        self.controller.observe_write(10.0, 11.0)
        decision = self.controller.decide(11.0, backlog=800_000)

        self.assertNotEqual(decision.mode, "write-protect")
        self.assertGreater(decision.index_share, 0.0)
