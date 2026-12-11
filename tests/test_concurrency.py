from __future__ import annotations

import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from distributed_semaphore import ClusterCoordinator, SharedLeaseView, StateMigrator


class ConcurrencyTests(unittest.TestCase):
    def test_concurrent_retries_return_one_grant(self) -> None:
        view = SharedLeaseView(4, view_id="retry-view", initial_cluster="a")
        source = ClusterCoordinator("a", view)
        workers = 24
        barrier = threading.Barrier(workers)

        def acquire_same() -> str:
            barrier.wait()
            admission = source.acquire("shared", request_id="same-request")
            self.assertIsNotNone(admission.grant)
            return admission.grant.lease_id

        with ThreadPoolExecutor(max_workers=workers) as pool:
            lease_ids = list(pool.map(lambda _: acquire_same(), range(workers)))

        self.assertEqual(len(set(lease_ids)), 1)
        self.assertEqual(view.used_permits, 1)
        report = view.events.validate()
        self.assertEqual(report.grants, 1)
        self.assertEqual(report.duplicate_holds, 0)
        self.assertEqual(report.early_releases, 0)

    def test_parallel_pumps_never_grant_a_waiter_twice(self) -> None:
        view = SharedLeaseView(7, view_id="pump-view", initial_cluster="a")
        source = ClusterCoordinator("a", view)
        target = ClusterCoordinator("b", view)
        for index in range(200):
            source.enqueue("queued", request_id=f"r-{index}")
        StateMigrator(source, target).migrate()

        grants = []
        grants_lock = threading.Lock()
        barrier = threading.Barrier(12)

        def pump_until_empty() -> None:
            barrier.wait()
            while True:
                batch = target.pump(limit=7)
                if not batch:
                    break
                with grants_lock:
                    grants.extend(batch)
                for grant in batch:
                    self.assertTrue(target.release(grant.lease_id))

        with ThreadPoolExecutor(max_workers=12) as pool:
            list(pool.map(lambda _: pump_until_empty(), range(12)))

        self.assertEqual(len(grants), 200)
        self.assertEqual(len({grant.waiter_id for grant in grants}), 200)
        self.assertEqual(view.used_permits, 0)
        report = view.events.validate()
        self.assertEqual(report.grants, 200)
        self.assertEqual(report.releases, 200)
        self.assertEqual(report.duplicate_holds, 0)


if __name__ == "__main__":
    unittest.main()
