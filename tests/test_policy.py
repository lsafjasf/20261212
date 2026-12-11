import unittest

from tombstone_tier.policy import (
    DEFAULT_COLD_WINDOW_SECONDS,
    DEFAULT_HOT_WINDOW_SECONDS,
    MAX_HOT_WINDOW_SECONDS,
    Tier,
    TierPolicy,
)


class TestTierPolicy(unittest.TestCase):
    def setUp(self) -> None:
        self.policy = TierPolicy()
        self.now_us = 10_000_000_000

    def test_boundary_is_inclusive(self) -> None:
        deleted_at = 0
        self.assertTrue(
            self.policy.is_window_elapsed(
                deleted_at,
                COLD_EXACT_US := int(DEFAULT_COLD_WINDOW_SECONDS * 1_000_000),
                Tier.COLD,
            )
        )
        self.assertFalse(
            self.policy.is_window_elapsed(
                deleted_at,
                int(DEFAULT_COLD_WINDOW_SECONDS * 1_000_000) - 1,
                Tier.COLD,
            )
        )
        self.assertTrue(
            self.policy.is_window_elapsed(
                deleted_at,
                int(DEFAULT_HOT_WINDOW_SECONDS * 1_000_000),
                Tier.HOT,
            )
        )

    def test_classify_hot_by_pre_delete_snapshot(self) -> None:
        tier = self.policy.classify(
            now_us=self.now_us,
            last_read_us=0,
            read_count=0,
            snapshot_active=True,
        )
        self.assertIs(tier, Tier.HOT)

    def test_classify_hot_by_read_heat(self) -> None:
        tier = self.policy.classify(
            now_us=self.now_us,
            last_read_us=self.now_us - 5_000_000,
            read_count=3,
            heat_score=3.0,
        )
        self.assertIs(tier, Tier.HOT)

    def test_classify_idle_past_threshold_is_cold(self) -> None:
        threshold_us = self.policy.idle_threshold_us
        tier = self.policy.classify(
            now_us=self.now_us,
            last_read_us=self.now_us - threshold_us - 1,
            read_count=10,
        )
        self.assertIs(tier, Tier.COLD)

    def test_classify_long_unread_without_reads_is_cold(self) -> None:
        tier = self.policy.classify(now_us=self.now_us)
        self.assertIs(tier, Tier.COLD)

    def test_classify_recently_read_is_not_cold_but_hot_by_heat(self) -> None:
        tier = self.policy.classify(
            now_us=self.now_us,
            last_read_us=self.now_us - 1_000_000,
            read_count=0,
            heat_score=2.5,
        )
        self.assertIs(tier, Tier.HOT)

    def test_hot_window_cannot_exceed_ten_minutes(self) -> None:
        with self.assertRaises(ValueError):
            TierPolicy(hot_window_seconds=MAX_HOT_WINDOW_SECONDS + 0.1)

    def test_negative_window_rejected(self) -> None:
        with self.assertRaises(ValueError):
            TierPolicy(cold_window_seconds=-1)
        with self.assertRaises(ValueError):
            TierPolicy(hot_window_seconds=-0.01)

    def test_purge_gate_requires_time_and_no_old_snapshot(self) -> None:
        deleted_at = 0
        exact_hot = self.policy.hot_window_us
        self.assertTrue(
            self.policy.purge_allowed(
                deleted_at_us=deleted_at,
                now_us=exact_hot,
                tier=Tier.HOT,
                active_snapshot_count=0,
            )
        )
        self.assertFalse(
            self.policy.purge_allowed(
                deleted_at_us=deleted_at,
                now_us=exact_hot - 1,
                tier=Tier.HOT,
                active_snapshot_count=0,
            )
        )
        self.assertFalse(
            self.policy.purge_allowed(
                deleted_at_us=deleted_at,
                now_us=exact_hot,
                tier=Tier.HOT,
                active_snapshot_count=1,
            )
        )
        self.assertFalse(
            self.policy.purge_allowed(
                deleted_at_us=deleted_at,
                now_us=exact_hot + 10_000_000,
                tier=Tier.HOT,
                snapshot_pinned=True,
            )
        )

    def test_windows_are_distinct_and_capped(self) -> None:
        self.assertLess(
            self.policy.cold_window_us,
            self.policy.hot_window_us,
        )
        self.assertEqual(self.policy.cold_window_seconds, 60.0)
        self.assertEqual(self.policy.hot_window_seconds, 600.0)
        self.assertLessEqual(
            self.policy.hot_window_us,
            int(MAX_HOT_WINDOW_SECONDS * 1_000_000),
        )

    def test_windows_must_be_ordered(self) -> None:
        with self.assertRaises(ValueError):
            TierPolicy(cold_window_seconds=600, hot_window_seconds=60)


if __name__ == "__main__":
    unittest.main()
