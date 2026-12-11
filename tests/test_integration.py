import os
import shutil
import threading
import time
import unittest

from replpipe.log import CommitLog
from replpipe.pipeline import ReplicationPipeline


class CatchUpIntegrationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.base = f"/tmp/replpipe-test-integ-{os.getpid()}-{id(self)}"
        self.replica_dirs = {
            rid: f"{self.base}/{rid}" for rid in ("r1", "r2", "r3", "r4")
        }

    def tearDown(self) -> None:
        shutil.rmtree(self.base, ignore_errors=True)

    def test_large_catchup_zero_duplicates(self) -> None:
        records = 50_000
        with ReplicationPipeline(
            self.base, self.replica_dirs, queue_size=256, fsync=False
        ) as pipeline:
            start = time.perf_counter()

            def producer(worker_id: int) -> None:
                for i in range(records // 4):
                    pipeline.submit(f"w{worker_id}-{i}".encode())

            threads = [
                threading.Thread(target=producer, args=(w,)) for w in range(4)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            hwm = pipeline.wait_until_durable(records - 1, timeout=60)
            elapsed = time.perf_counter() - start

            self.assertEqual(hwm, records - 1)
            stats = pipeline.stats()
            self.assertEqual(stats.duplicate_submissions, 0)
            for replica in pipeline._replicas.values():
                replica_stats = replica.stats()
                self.assertEqual(replica_stats.committed, records)
                self.assertEqual(replica_stats.duplicates, 0)

        # Every durable log independently contains the full contiguous range.
        with CommitLog(f"{self.base}/leader", fsync=False) as leader:
            self.assertEqual(leader.last_lsn, records - 1)
        for path in self.replica_dirs.values():
            with CommitLog(path, fsync=False) as replica_log:
                self.assertEqual(replica_log.last_lsn, records - 1)
                lsns = [lsn for lsn, _ in replica_log.iter_records()]
                self.assertEqual(lsns, list(range(records)))
        self.assertLess(elapsed, 600)

    def test_redelivery_after_restart_is_idempotent(self) -> None:
        with ReplicationPipeline(
            self.base, self.replica_dirs, queue_size=64, fsync=False
        ) as pipeline:
            for i in range(500):
                pipeline.submit(f"e{i}".encode())
            pipeline.wait_until_durable(499, timeout=30)

        # Reopen and re-apply the same LSNs to every replica log directly.
        leader = CommitLog(f"{self.base}/leader", fsync=False)
        replicas = [CommitLog(path, fsync=False) for path in self.replica_dirs.values()]
        for lsn, payload in leader.iter_records():
            for replica_log in replicas:
                self.assertFalse(replica_log.append(lsn, payload))
        for replica_log in replicas:
            self.assertEqual(replica_log.last_lsn, 499)
            replica_log.close()
        leader.close()


if __name__ == "__main__":
    unittest.main()
