import threading
import unittest

from replpipe.errors import AckRegressionError
from replpipe.hwm import HighWatermarkTracker, INITIAL_LSN


class HighWatermarkTrackerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tracker = HighWatermarkTracker(["r1", "r2", "r3"])

    def test_initial_watermark(self) -> None:
        self.assertEqual(self.tracker.watermark, INITIAL_LSN)
        self.assertEqual(self.tracker.snapshot(), {"r1": -1, "r2": -1, "r3": -1})

    def test_watermark_is_minimum_ack(self) -> None:
        self.tracker.advance("r1", 10)
        self.tracker.advance("r2", 8)
        self.assertEqual(self.tracker.watermark, -1)
        self.tracker.advance("r3", 5)
        self.assertEqual(self.tracker.watermark, 5)
        self.tracker.advance("r3", 9)
        self.assertEqual(self.tracker.watermark, 8)

    def test_watermark_never_regresses_on_duplicate_ack(self) -> None:
        for rid, lsn in (("r1", 4), ("r2", 4), ("r3", 4)):
            self.tracker.advance(rid, lsn)
        self.assertEqual(self.tracker.watermark, 4)
        self.assertEqual(self.tracker.advance("r2", 4), 4)
        self.assertEqual(self.tracker.watermark, 4)

    def test_ack_regression_is_rejected(self) -> None:
        self.tracker.advance("r1", 7)
        with self.assertRaises(AckRegressionError):
            self.tracker.advance("r1", 6)
        # The rejected ack must not move the stored boundary.
        self.assertEqual(self.tracker.acked_lsn("r1"), 7)

    def test_unknown_replica_rejected(self) -> None:
        with self.assertRaises(KeyError):
            self.tracker.advance("ghost", 1)

    def test_duplicate_ids_rejected(self) -> None:
        with self.assertRaises(ValueError):
            HighWatermarkTracker(["a", "a"])

    def test_wait_for_blocks_and_unblocks(self) -> None:
        result = []

        def waiter() -> None:
            result.append(self.tracker.wait_for(3, timeout=5))

        thread = threading.Thread(target=waiter)
        thread.start()
        for rid in ("r1", "r2", "r3"):
            self.tracker.advance(rid, 3)
        thread.join(1)
        self.assertEqual(result, [3])

    def test_wait_for_timeout(self) -> None:
        from replpipe.errors import ConfirmationTimeout

        with self.assertRaises(ConfirmationTimeout):
            self.tracker.wait_for(100, timeout=0.05)


if __name__ == "__main__":
    unittest.main()
