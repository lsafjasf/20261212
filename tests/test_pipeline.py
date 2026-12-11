import os
import shutil
import threading
import unittest

from replpipe.errors import AckRegressionError
from replpipe.pipeline import ReplicationPipeline


class PipelineTest(unittest.TestCase):
    def setUp(self) -> None:
        self.base = f"/tmp/replpipe-test-pipe-{os.getpid()}-{id(self)}"
        self.replica_dirs = {
            rid: f"{self.base}/{rid}" for rid in ("r1", "r2", "r3")
        }
        self.pipeline = ReplicationPipeline(
            self.base, self.replica_dirs, queue_size=32, fsync=False
        )

    def tearDown(self) -> None:
        self.pipeline.close()
        shutil.rmtree(self.base, ignore_errors=True)

    def test_fanout_and_hwm(self) -> None:
        lsns = [self.pipeline.submit(f"e{i}".encode()) for i in range(100)]
        self.assertEqual(lsns, list(range(100)))
        final = self.pipeline.wait_until_durable(99, timeout=10)
        self.assertEqual(final, 99)
        self.assertEqual(self.pipeline.watermark, 99)
        for replica in self.pipeline._replicas.values():
            self.assertEqual(replica.acked_lsn, 99)
            self.assertEqual(replica.stats().committed, 100)

    def test_duplicate_submission_returns_same_lsn(self) -> None:
        first = self.pipeline.submit(b"idempotent", dedupe_key=b"key-1")
        second = self.pipeline.submit(b"idempotent", dedupe_key=b"key-1")
        third = self.pipeline.submit(b"idempotent", dedupe_key=b"key-1")
        self.assertEqual(first, second)
        self.assertEqual(second, third)
        self.pipeline.wait_until_durable(first, timeout=10)
        stats = self.pipeline.stats()
        self.assertEqual(stats.submitted, 1)
        self.assertEqual(stats.duplicate_submissions, 2)
        for replica in self.pipeline._replicas.values():
            self.assertEqual(replica.stats().committed, 1)
            self.assertEqual(replica.stats().duplicates, 0)

    def test_concurrent_producers_have_contiguous_lsns(self) -> None:
        results: list[int] = []
        lock = threading.Lock()

        def producer(worker_id: int) -> None:
            local = []
            for i in range(200):
                local.append(self.pipeline.submit(f"w{worker_id}-{i}".encode()))
            with lock:
                results.extend(local)

        threads = [threading.Thread(target=producer, args=(w,)) for w in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sorted(results), list(range(1600)))
        self.pipeline.wait_until_durable(1599, timeout=15)
        for replica in self.pipeline._replicas.values():
            self.assertEqual(replica.stats().committed, 1600)
            self.assertEqual(replica.stats().duplicates, 0)

    def test_stale_ack_cannot_regress_watermark(self) -> None:
        lsn = self.pipeline.submit(b"x")
        self.pipeline.wait_until_durable(lsn, timeout=10)
        tracker = self.pipeline._tracker
        current = tracker.watermark
        with self.assertRaises(AckRegressionError):
            tracker.advance("r1", current - 1)
        self.assertEqual(tracker.watermark, current)

    def test_durability_survives_reopen(self) -> None:
        from replpipe.log import CommitLog

        for i in range(25):
            self.pipeline.submit(f"d{i}".encode())
        self.pipeline.wait_until_durable(24, timeout=10)
        self.pipeline.close()
        leader = CommitLog(f"{self.base}/leader", fsync=False)
        self.assertEqual(leader.last_lsn, 24)
        self.assertEqual(leader.read(24), b"d24")
        leader.close()
        for rid, path in self.replica_dirs.items():
            with CommitLog(path, fsync=False) as replica_log:
                self.assertEqual(replica_log.last_lsn, 24, rid)


if __name__ == "__main__":
    unittest.main()
