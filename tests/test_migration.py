from __future__ import annotations

import threading
import time
import unittest
import uuid

from flag_migration import (
    FlagClient,
    MemoryFlagStore,
    MigrationCoordinator,
    RequestLog,
    RouteRegistry,
    WriteGateway,
    canonical_checksum,
    VerificationError,
)


def build_system(read_delay: float = 0.0, write_delay: float = 0.0):
    source = MemoryFlagStore("old-store", read_delay, write_delay)
    target = MemoryFlagStore("new-store", read_delay, write_delay)
    registry = RouteRegistry("old-store")
    log = RequestLog()
    coordinator = MigrationCoordinator(source, target, registry)
    clients = {
        source.name: source,
        target.name: target,
    }
    gateway = WriteGateway(coordinator, log, "write-gateway")
    return source, target, registry, log, coordinator, clients, gateway


class MigrationProtocolTests(unittest.TestCase):
    def test_snapshot_cdc_and_cutover_preserve_every_flag(self) -> None:
        source, target, registry, log, coordinator, stores, gateway = build_system()
        source.put_changes(
            {"dark_mode": "on", "beta_panel": "off", "rollout_pct": "10"},
            "seed",
        )
        coordinator.bootstrap()

        for index in range(50):
            source.put_changes(
                {"rollout_pct": str(index), f"flag_{index}": f"v{index}"},
                f"source-write-{index}",
            )
        coordinator.replicate_caught_up()
        route = coordinator.cutover()

        self.assertEqual(route.epoch, 2)
        self.assertEqual(route.store_name, "new-store")
        self.assertEqual(source.snapshot().state, target.snapshot().state)
        self.assertEqual(source.snapshot().checksum, route.checksum)
        self.assertLess(coordinator.cutover_seconds or 0.0, 5.0)

        gateway.write({"after_cutover": "yes"}, "after-cutover")
        client = FlagClient("reader", registry, stores, log, use_route_cache=False)
        values = client.evaluate(
            ["dark_mode", "beta_panel", "rollout_pct", "flag_49", "after_cutover"],
            "final-read",
        )
        self.assertEqual(
            values,
            {
                "dark_mode": "on",
                "beta_panel": "off",
                "rollout_pct": "49",
                "flag_49": "v49",
                "after_cutover": "yes",
            },
        )
        final_record = log.records()[-1]
        self.assertTrue(final_record.ok)
        self.assertEqual(final_record.store_name, "new-store")

    def test_cached_old_generation_is_fenced_and_retried_without_stale_result(self) -> None:
        source, target, registry, log, coordinator, stores, _ = build_system()
        source.put_changes({"a": "1", "b": "2"}, "seed")
        coordinator.bootstrap()
        old_route = registry.current()
        route = coordinator.cutover()

        client = FlagClient("stale-cache-reader", registry, stores, log, True)
        client.update_route_cache(old_route)
        snapshot = client.read_bundle("stale-cache-request")

        self.assertEqual(snapshot.checksum, route.checksum)
        record = log.records()[-1]
        self.assertTrue(record.ok)
        self.assertEqual(record.attempts, 2)
        self.assertEqual(record.stale_attempts, 1)
        self.assertEqual(record.epoch, route.epoch)
        self.assertEqual(record.store_name, route.store_name)
        self.assertEqual(log.summary()["stale_generation_served"], 0)

    def test_failed_verification_rolls_back_to_old_store(self) -> None:
        source, target, registry, log, coordinator, stores, gateway = build_system()
        source.put_changes({"a": "1"}, "seed")
        coordinator.bootstrap()
        target._state["unexpected"] = "divergent"  # simulate partial replication drift

        with self.assertRaises(VerificationError):
            coordinator.cutover()

        self.assertEqual(coordinator.phase, "ROLLED_BACK")
        self.assertEqual(registry.current().store_name, "old-store")
        self.assertIsNone(source.fence_epoch)
        result = gateway.write({"a": "updated-after-rollback"}, "rollback-write")
        self.assertEqual(result.seq, 2)
        self.assertEqual(source.snapshot().state["a"], "updated-after-rollback")
        self.assertEqual(log.summary()["failed"], 0)

    def test_cdc_events_are_ordered_and_duplicates_are_idempotent(self) -> None:
        source = MemoryFlagStore("old")
        target = MemoryFlagStore("new")
        source.put_changes({"a": "1"}, "w1")
        event = source.events_after(0)[0]

        self.assertTrue(target.apply_event(event))
        self.assertFalse(target.apply_event(event))
        source.put_changes({"a": "2"}, "w2")
        next_event = source.events_after(event.seq)[0]
        self.assertTrue(target.apply_event(next_event))
        self.assertEqual(target.snapshot().state, {"a": "2"})

        from flag_migration.model import ChangeEvent, SequenceGapError

        gap = ChangeEvent(99, {"a": "bad"}, "gap")
        with self.assertRaises(SequenceGapError):
            target.apply_event(gap)


class ConcurrentMigrationTests(unittest.TestCase):
    def test_correlated_bundles_never_mix_stores_or_generations(self) -> None:
        keys = [f"switch_{index:02d}" for index in range(24)]
        source, target, registry, log, coordinator, stores, gateway = build_system(
            read_delay=0.00005, write_delay=0.0001
        )
        source.put_changes({key: "initial-combo" for key in keys}, "initial")
        coordinator.bootstrap()
        coordinator.start_replicator(interval_seconds=0.001)

        readers = [
            FlagClient(f"reader-{index}", registry, stores, log, True)
            for index in range(8)
        ]
        for reader in readers:
            reader.update_route_cache(registry.current())

        stop = threading.Event()
        observations: list[tuple[int, str, dict[str, str]]] = []
        observations_lock = threading.Lock()
        thread_errors: list[BaseException] = []
        errors_lock = threading.Lock()

        def reader_loop(reader: FlagClient) -> None:
            try:
                while not stop.is_set():
                    snapshot = reader.read_bundle()
                    with observations_lock:
                        observations.append(
                            (snapshot.seq, snapshot.checksum, dict(snapshot.state))
                        )
            except BaseException as exc:  # noqa: BLE001 - reported by test thread
                with errors_lock:
                    thread_errors.append(exc)

        def writer_loop(writer_id: int) -> None:
            sequence = 0
            try:
                while not stop.is_set():
                    combo = f"combo-{writer_id}-{sequence}-{uuid.uuid4().hex[:6]}"
                    gateway.write({key: combo for key in keys},
                                   f"write-{writer_id}-{sequence}")
                    sequence += 1
            except BaseException as exc:  # noqa: BLE001 - reported by test thread
                with errors_lock:
                    thread_errors.append(exc)

        threads = [threading.Thread(target=reader_loop, args=(reader,), daemon=True)
                   for reader in readers]
        threads += [threading.Thread(target=writer_loop, args=(index,), daemon=True)
                    for index in range(6)]
        for thread in threads:
            thread.start()

        time.sleep(0.15)
        route = coordinator.cutover()
        for _ in range(30):
            current = registry.current()
            for reader in readers:
                reader.update_route_cache(current)
            time.sleep(0.005)
        time.sleep(0.20)
        stop.set()
        for thread in threads:
            thread.join(timeout=5.0)
        coordinator.stop_replicator()

        self.assertFalse(thread_errors, [repr(item) for item in thread_errors])
        self.assertFalse(any(thread.is_alive() for thread in threads))
        summary = log.summary()
        self.assertEqual(summary["failed"], 0, log.records()[-10:])
        self.assertLess(summary["error_rate"], 0.0005)
        self.assertIsNotNone(coordinator.cutover_seconds)
        self.assertLess(coordinator.cutover_seconds or 0.0, 5.0)
        self.assertEqual(route.store_name, "new-store")
        self.assertEqual(source.snapshot().checksum, route.checksum)

        self.assertGreater(len(observations), 100)
        for seq, checksum, state in observations:
            self.assertEqual(checksum, canonical_checksum(state))
            self.assertEqual(set(state), set(keys))
            # Every flag in one response belongs to the same atomic combo batch.
            self.assertEqual(len(set(state.values())), 1, (seq, state))

        read_records = [item for item in log.records() if item.kind == "read"]
        self.assertTrue(any(item.stale_attempts > 0 for item in read_records))
        self.assertTrue(all(item.ok for item in read_records))
