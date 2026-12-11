import asyncio
import unittest

from callback_registry import (
    CallbackRegistry,
    FrozenTenantError,
    NoSubscriberError,
    Priority,
    StaleGenerationError,
    TenantConfig,
    TenantState,
)


class RegistryTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.registry = CallbackRegistry(
            TenantConfig(
                freeze_timeout=2.0,
                low_priority_max_delay=0.25,
                low_priority_promotion_margin=0.05,
            )
        )

    async def asyncTearDown(self) -> None:
        await self.registry.close(timeout=2.0)

    async def test_freeze_seals_new_work_and_drains_in_flight(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        delivered: list[int] = []

        async def callback(notification) -> None:
            started.set()
            await release.wait()
            delivered.append(notification.id)

        lease = await self.registry.create_tenant("exiting", callback)
        for index in range(3):
            await self.registry.submit(lease, index)
        await asyncio.wait_for(started.wait(), 1.0)

        freeze_task = asyncio.create_task(self.registry.freeze(lease))
        await asyncio.sleep(0.01)
        self.assertEqual(
            (await self.registry.snapshot(lease)).state, TenantState.FREEZING
        )
        with self.assertRaises(FrozenTenantError):
            await self.registry.submit(lease, "late")

        release.set()
        report = await asyncio.wait_for(freeze_task, 1.0)
        self.assertEqual(report.generation, 1)
        self.assertEqual(report.queued_at_seal, 2)
        self.assertEqual(delivered, [1, 2, 3])
        snapshot = await self.registry.snapshot(lease)
        self.assertEqual(snapshot.state, TenantState.FROZEN)
        self.assertEqual(snapshot.pending, 0)
        self.assertEqual(snapshot.accepted, 3)
        self.assertEqual(snapshot.delivered, 3)
        self.assertEqual(self.registry.metrics.cross_generation_callbacks, 0)

    async def test_resume_rotates_generation_and_stale_lease_is_rejected(self) -> None:
        first_deliveries: list[int] = []
        second_deliveries: list[int] = []

        async def first(notification) -> None:
            first_deliveries.append(notification.generation)

        async def second(notification) -> None:
            second_deliveries.append(notification.generation)

        lease = await self.registry.create_tenant("tenant", first)
        await self.registry.submit(lease, "one")
        await self.registry.freeze(lease)
        report = await self.registry.resume(lease, second)
        self.assertEqual(report.previous_generation, 1)
        self.assertEqual(report.generation, 2)

        with self.assertRaises(StaleGenerationError):
            await self.registry.submit(lease, "stale")
        await self.registry.submit(report.lease, "fresh")
        await asyncio.sleep(0.02)

        self.assertEqual(first_deliveries, [1])
        self.assertEqual(second_deliveries, [2])
        self.assertEqual(self.registry.metrics.stale_rejected, 1)
        self.assertEqual(self.registry.metrics.cross_generation_callbacks, 0)

    async def test_resume_without_callback_requires_registration(self) -> None:
        lease = await self.registry.create_tenant("tenant", lambda _: None)
        await self.registry.freeze(lease)
        report = await self.registry.resume(lease, None)

        with self.assertRaises(NoSubscriberError):
            await self.registry.submit(report.lease, "no subscriber")
        new_lease = await self.registry.register(report.lease, lambda _: None)
        await self.registry.submit(new_lease, "registered")

    async def test_high_and_normal_preempt_low_but_low_hits_deadline(self) -> None:
        release = asyncio.Event()
        order: list[tuple[Priority, int]] = []

        async def callback(notification) -> None:
            if notification.payload == "block":
                await release.wait()
            order.append((notification.priority, notification.payload))

        lease = await self.registry.create_tenant("priority", callback)
        await self.registry.submit(lease, "block", Priority.NORMAL)
        await asyncio.sleep(0)
        await self.registry.submit(lease, "low", Priority.LOW)
        await self.registry.submit(lease, "normal", Priority.NORMAL)
        await self.registry.submit(lease, "high", Priority.HIGH)
        await asyncio.sleep(0.1)
        release.set()
        await self.registry.freeze(lease)

        payloads = [payload for _, payload in order]
        self.assertEqual(payloads[0], "block")
        self.assertLess(
            payloads.index("high"), payloads.index("normal")
        )
        self.assertLess(payloads.index("normal"), payloads.index("low"))

    async def test_low_priority_is_promoted_before_twelve_second_budget(self) -> None:
        release = asyncio.Event()
        delivered_at: dict[str, float] = {}

        async def callback(notification) -> None:
            if notification.payload == "block":
                await release.wait()
            delivered_at[notification.payload] = asyncio.get_running_loop().time()

        config = TenantConfig(
            low_priority_max_delay=0.15,
            low_priority_promotion_margin=0.02,
            freeze_timeout=2.0,
        )
        lease = await self.registry.create_tenant("aging", callback, config)
        await self.registry.submit(lease, "block", Priority.HIGH)
        await asyncio.sleep(0)
        accepted_at = asyncio.get_running_loop().time()
        await self.registry.submit(lease, "low", Priority.LOW)
        for index in range(40):
            await self.registry.submit(lease, f"h{index}", Priority.HIGH)
        await asyncio.sleep(0.03)
        release.set()
        await self.registry.freeze(lease)

        self.assertLessEqual(delivered_at["low"] - accepted_at, 0.15)

    async def test_slow_draining_tenant_does_not_block_healthy_tenant(self) -> None:
        release = asyncio.Event()
        healthy_latencies: list[float] = []

        async def exiting_callback(_notification) -> None:
            await release.wait()

        async def healthy_callback(notification) -> None:
            await asyncio.sleep(0.001)
            healthy_latencies.append(notification.age_ms())

        exiting = await self.registry.create_tenant("exiting", exiting_callback)
        healthy = await self.registry.create_tenant("healthy", healthy_callback)
        await self.registry.submit(exiting, "slow")
        await asyncio.sleep(0)
        freeze_task = asyncio.create_task(self.registry.freeze(exiting))
        await asyncio.sleep(0)

        for index in range(30):
            await self.registry.submit(healthy, index, Priority.HIGH)
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.02)
        release.set()
        await freeze_task
        await self.registry.freeze(healthy)

        p99 = self.registry.metrics.latency_p99_ms(
            tenant_id="healthy", priorities=[Priority.HIGH, Priority.NORMAL]
        )
        self.assertLess(p99, 140.0)
        self.assertTrue(healthy_latencies)

    async def test_concurrent_submit_and_freeze_linearize(self) -> None:
        delivered: list[int] = []

        async def callback(notification) -> None:
            await asyncio.sleep(0.001)
            delivered.append(notification.id)

        lease = await self.registry.create_tenant("race", callback)

        async def submit_one(index: int):
            return await self.registry.submit(lease, index, Priority.HIGH)

        submissions = [
            asyncio.create_task(submit_one(index)) for index in range(30)
        ]
        freeze_task = asyncio.create_task(self.registry.freeze(lease))
        results = await asyncio.gather(
            *submissions, freeze_task, return_exceptions=True
        )

        accepted_receipts = [
            result
            for result in results[:-1]
            if not isinstance(result, BaseException)
        ]
        rejected = [
            result
            for result in results[:-1]
            if isinstance(result, FrozenTenantError)
        ]
        await asyncio.gather(
            *(receipt.wait(1.0) for receipt in accepted_receipts)
        )
        snapshot = await self.registry.snapshot(lease)
        self.assertEqual(snapshot.state, TenantState.FROZEN)
        self.assertEqual(snapshot.accepted, len(accepted_receipts))
        self.assertEqual(snapshot.delivered, len(accepted_receipts))
        self.assertEqual(len(delivered), len(accepted_receipts))
        self.assertEqual(snapshot.rejected, len(rejected))
        self.assertEqual(self.registry.metrics.cross_generation_callbacks, 0)

    async def test_retry_succeeds_and_permanent_failure_is_visible(self) -> None:
        attempts = 0

        async def flaky(_notification) -> None:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise RuntimeError("transient")

        config = TenantConfig(
            max_attempts=3, retry_backoff=0.001, freeze_timeout=2.0
        )
        lease = await self.registry.create_tenant("flaky", flaky, config)
        receipt = await self.registry.submit(lease, "retry")
        await receipt.wait(1.0)
        await self.registry.freeze(lease)
        self.assertEqual(attempts, 3)
        self.assertEqual(self.registry.metrics.retries, 2)
        self.assertEqual(self.registry.metrics.failed, 0)

        async def broken(_notification) -> None:
            raise RuntimeError("permanent")

        broken_lease = await self.registry.create_tenant("broken", broken, config)
        failed_receipt = await self.registry.submit(broken_lease, "fail")
        with self.assertRaises(RuntimeError):
            await failed_receipt.wait(1.0)
        await self.registry.freeze(broken_lease)
        snapshot = await self.registry.snapshot(broken_lease)
        self.assertEqual(snapshot.failed, 1)
        self.assertEqual(snapshot.delivered, 0)

    async def test_close_cancels_receipt_during_retry_backoff(self) -> None:
        attempts = 0

        async def always_fails(_notification) -> None:
            nonlocal attempts
            attempts += 1
            raise RuntimeError("retry later")

        config = TenantConfig(
            max_attempts=5,
            retry_backoff=10.0,
            freeze_timeout=5.0,
        )
        lease = await self.registry.create_tenant("closing", always_fails, config)
        receipt = await self.registry.submit(lease, "cancel me")
        await asyncio.sleep(0.02)
        self.assertEqual(attempts, 1)

        await self.registry.close(timeout=0.01)
        with self.assertRaises(asyncio.CancelledError):
            await receipt.wait(0.1)
