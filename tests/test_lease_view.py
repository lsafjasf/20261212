from __future__ import annotations

import unittest

from distributed_semaphore import (
    ClusterCoordinator,
    SharedLeaseView,
    WaiterStatus,
)


class LeaseViewTests(unittest.TestCase):
    def setUp(self) -> None:
        self.view = SharedLeaseView(3, view_id="test-view", initial_cluster="a")
        self.a = ClusterCoordinator("a", self.view)
        self.b = ClusterCoordinator("b", self.view)

    def test_capacity_and_release_exactly_once(self) -> None:
        grants = []
        for index in range(5):
            admission = self.a.acquire("holder", request_id=f"r-{index}")
            grants.append(admission)
        self.assertEqual(self.view.used_permits, 3)
        self.assertEqual(self.view.queued_count, 2)
        self.assertTrue(grants[0].granted)
        self.assertFalse(grants[3].granted)

        lease_id = grants[0].grant.lease_id
        self.assertTrue(self.a.release(lease_id, holder="holder"))
        self.assertFalse(self.a.release(lease_id, holder="holder"))
        self.assertEqual(self.view.used_permits, 2)
        stats = self.view.release_stats
        self.assertEqual(stats["early"], 0)
        self.assertEqual(stats["duplicate"], 1)

    def test_release_before_grant_is_rejected_without_audit_event(self) -> None:
        self.assertFalse(self.a.release("never-granted", holder="holder"))
        report = self.view.events.validate()
        self.assertTrue(report.ok)
        self.assertEqual(report.releases, 0)
        self.assertEqual(report.early_releases, 0)
        self.assertEqual(self.view.release_stats["early"], 1)

    def test_duplicate_request_id_is_idempotent(self) -> None:
        first = self.a.enqueue(
            "holder", request_id="same", waiter_id="waiter-same"
        )
        again = self.a.enqueue(
            "holder", request_id="same", waiter_id="ignored-on-retry"
        )
        self.assertEqual(first.waiter, again.waiter)
        self.assertEqual(self.view.queued_count, 1)
        self.assertEqual(self.view.events.validate().enqueues, 1)

    def test_fractional_wait_does_not_skip_fifo_head(self) -> None:
        held = [
            self.a.acquire("held", request_id=f"held-{index}").grant
            for index in range(2)
        ]
        self.a.enqueue("big", permits=2, request_id="big")
        self.a.enqueue("small", permits=1, request_id="small")
        self.assertEqual(self.view.pump("a", limit=1), [])
        self.assertTrue(self.a.release(held[0].lease_id))
        first = self.view.pump("a", limit=1)
        self.assertEqual(len(first), 1)
        self.assertEqual(first[0].permits, 2)
        self.assertEqual(self.view.queued_count, 1)

    def test_cancel_is_lazy_and_never_grants(self) -> None:
        admission = self.a.enqueue("holder", request_id="cancelled")
        self.assertTrue(self.a.cancel(admission.waiter.waiter_id))
        self.assertFalse(self.a.cancel(admission.waiter.waiter_id))
        self.assertEqual(self.view.used_permits, 0)
        self.assertEqual(self.a.pump(), [])
        self.assertEqual(
            self.view._waiter_status[admission.waiter.waiter_id],
            WaiterStatus.CANCELLED,
        )


if __name__ == "__main__":
    unittest.main()
