from __future__ import annotations

import unittest

from distributed_semaphore import (
    AuditEvent,
    AuditEventKind,
    AuditLog,
    ClusterCoordinator,
    SemaphoreError,
    SharedLeaseView,
    StaleFenceError,
    StateMigrator,
)


class MigrationTests(unittest.TestCase):
    def _pair(
        self, capacity: int = 8
    ) -> tuple[SharedLeaseView, ClusterCoordinator, ClusterCoordinator]:
        view = SharedLeaseView(
            capacity, view_id="migration-view", initial_cluster="a"
        )
        return view, ClusterCoordinator("a", view), ClusterCoordinator("b", view)

    def test_waiters_and_active_grants_survive_cutover(self) -> None:
        view, source, target = self._pair(capacity=2)
        old_grants = [
            source.acquire("old", request_id=f"old-{index}").grant
            for index in range(2)
        ]
        for index in range(5):
            source.enqueue("queued", request_id=f"q-{index}")
        migrator = StateMigrator(source, target)
        plan = migrator.prepare()
        self.assertEqual(plan.target_recovered_handles, 5)
        migrator.freeze(plan)
        late = source.enqueue("late", request_id="late")
        self.assertFalse(late.granted)
        migrator.switch(plan)
        self.assertEqual(migrator.recover_target(plan), 6)
        self.assertEqual(view.active_cluster, "b")

        with self.assertRaises(StaleFenceError):
            source.acquire("stale", request_id="stale")
        self.assertTrue(source.release(old_grants[0].lease_id, holder="old"))
        self.assertEqual(view.used_permits, 1)
        granted = target.pump(limit=1)
        self.assertEqual(granted[0].holder, "queued")
        self.assertEqual(view.used_permits, 2)
        report = view.events.validate()
        self.assertTrue(report.ok, report.violations)

    def test_abort_keeps_source_authoritative_after_fence(self) -> None:
        view, source, target = self._pair(capacity=4)
        admission = source.enqueue("waiting", request_id="waiting")
        migrator = StateMigrator(source, target)
        plan = migrator.prepare()
        migrator.freeze(plan)
        with self.assertRaises(StaleFenceError):
            target.pump()
        old_generation = view.generation
        route = migrator.abort(plan)
        self.assertEqual(route.active_cluster, "a")
        self.assertGreater(route.generation, old_generation)
        self.assertEqual(source.pump()[0].request_id, admission.waiter.request_id)

    def test_source_cluster_crash_does_not_duplicate_waiters(self) -> None:
        view, source, target = self._pair(capacity=1)
        source.enqueue("first", request_id="first")
        source.enqueue("second", request_id="second")
        plan = StateMigrator(source, target).migrate()
        source.crash()
        self.assertEqual(target.recover_handles(), 2)
        grants = target.pump(limit=1)
        self.assertEqual(len(grants), 1)
        self.assertEqual(view.used_permits, 1)
        self.assertEqual(target.recover_handles(), 2)
        with self.assertRaises(SemaphoreError):
            source.pump()
        self.assertEqual(view.events.validate().duplicate_holds, 0)
        self.assertEqual(plan.target_recovered_handles, 2)

    def test_migrators_require_one_shared_view(self) -> None:
        first = SharedLeaseView(2, view_id="one", initial_cluster="a")
        second = SharedLeaseView(2, view_id="two", initial_cluster="b")
        source = ClusterCoordinator("a", first)
        target = ClusterCoordinator("b", second)
        with self.assertRaises(ValueError):
            StateMigrator(source, target)

    def test_audit_rejects_duplicate_hold_and_early_release(self) -> None:
        log = AuditLog(capacity=1)
        base = dict(cluster_id="a", generation=1, fence_token=1)
        log.extend(
            [
                AuditEvent(
                    seq=1,
                    kind=AuditEventKind.GRANT,
                    permits=1,
                    used_permits=1,
                    lease_id="L1",
                    waiter_id="W1",
                    request_id="R1",
                    holder="h",
                    **base,
                ),
                AuditEvent(
                    seq=2,
                    kind=AuditEventKind.GRANT,
                    permits=1,
                    used_permits=2,
                    lease_id="L1",
                    waiter_id="W2",
                    request_id="R2",
                    holder="h",
                    **base,
                ),
                AuditEvent(
                    seq=3,
                    kind=AuditEventKind.RELEASE,
                    permits=1,
                    lease_id="missing",
                    **base,
                ),
            ]
        )
        report = log.validate()
        self.assertFalse(report.ok)
        self.assertGreater(report.duplicate_holds, 0)
        self.assertGreater(report.early_releases, 0)


if __name__ == "__main__":
    unittest.main()
