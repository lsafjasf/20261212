import os
import shutil
import unittest

from replpipe.replica import Replica


class ReplicaTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = f"/tmp/replpipe-test-rep-{os.getpid()}-{id(self)}"
        self.replica = Replica("r1", self.dir, queue_size=8, fsync=False)

    def tearDown(self) -> None:
        self.replica.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_commits_in_order_and_acks(self) -> None:
        for lsn in range(50):
            self.replica.offer(lsn, f"p{lsn}".encode())
        self.replica.drain(timeout=5)
        self.assertEqual(self.replica.acked_lsn, 49)
        stats = self.replica.stats()
        self.assertEqual((stats.received, stats.committed, stats.duplicates), (50, 50, 0))
        self.assertEqual(self.replica.log.read(49), b"p49")

    def test_redelivery_is_deduplicated(self) -> None:
        for lsn in range(10):
            self.replica.offer(lsn, f"p{lsn}".encode())
        self.replica.drain(timeout=5)
        for lsn in range(10):
            self.replica.offer(lsn, f"p{lsn}".encode())
        self.replica.drain(timeout=5)
        stats = self.replica.stats()
        self.assertEqual(stats.received, 20)
        self.assertEqual(stats.committed, 10)
        self.assertEqual(stats.duplicates, 10)
        self.assertEqual(self.replica.acked_lsn, 9)

    def test_backpressure_from_bounded_queue(self) -> None:
        # Freeze the consumer so the bounded queue actually fills.
        self.replica.pause_consumption()
        with self.assertRaises(Exception):
            for lsn in range(64):
                self.replica.offer(lsn, b"x", timeout=0.01)
        self.replica.resume_consumption()
        self.replica.drain(timeout=5)


if __name__ == "__main__":
    unittest.main()
