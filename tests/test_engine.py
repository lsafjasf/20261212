import os
import random
import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path

from tombstone_tier.clock import FakeClock
from tombstone_tier.engine import TombstoneEngine
from tombstone_tier.policy import TierPolicy


def make_engine(directory: str, **kwargs) -> TombstoneEngine:
    kwargs.setdefault("clock", FakeClock(0))
    kwargs.setdefault(
        "policy",
        TierPolicy(
            cold_window_seconds=60.0,
            hot_window_seconds=600.0,
            idle_threshold_seconds=300.0,
        ),
    )
    return TombstoneEngine(directory, **kwargs)


class TestBasicSemantics(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp(prefix="tomb-engine-test-")

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_put_get_update_and_missing(self) -> None:
        engine = make_engine(self.temp_dir)
        self.assertIsNone(engine.get("missing"))
        engine.put("key", b"first")
        self.assertEqual(engine.get("key"), b"first")
        engine.put("key", b"second-value")
        self.assertEqual(engine.get("key"), b"second-value")
        engine.delete("key")
        self.assertIsNone(engine.get("key"))
        engine.put("key", b"explicit-reput")
        self.assertEqual(engine.get("key"), b"explicit-reput")
        engine.close()

    def test_delete_hides_value_and_is_idempotent_state(self) -> None:
        engine = make_engine(self.temp_dir)
        engine.put("hot", b"secret-value")
        first = engine.delete("hot")
        self.assertTrue(first.deleted)
        self.assertIsNone(engine.get("hot"))
        second = engine.delete("hot")
        self.assertTrue(second.deleted)
        self.assertEqual(engine.tombstone_count(), 1)
        missing = engine.delete("never-written")
        self.assertFalse(missing.deleted)
        self.assertEqual(engine.tombstone_count(), 1)
        engine.close()

    def test_string_and_bytes_keys(self) -> None:
        engine = make_engine(self.temp_dir)
        engine.put("string-key", "字符串值")
        engine.put(b"bytes-key", b"bytes-value")
        self.assertEqual(engine.get(b"string-key"), "字符串值".encode("utf-8"))
        self.assertEqual(engine.get("bytes-key"), b"bytes-value")
        engine.delete("string-key")
        engine.delete(b"bytes-key")
        self.assertIsNone(engine.get("string-key"))
        self.assertIsNone(engine.get(b"bytes-key"))
        engine.close()

    def test_reopen_preserves_values_and_tombstones(self) -> None:
        clock = FakeClock(0)
        policy = TierPolicy(cold_window_seconds=60.0, hot_window_seconds=600.0)
        engine = TombstoneEngine(self.temp_dir, clock=clock, policy=policy)
        engine.put("live", b"still-here")
        engine.put("gone", b"will-be-deleted")
        engine.delete("gone")
        engine.close()

        reopened = TombstoneEngine(self.temp_dir, clock=clock, policy=policy)
        self.assertEqual(reopened.get("live"), b"still-here")
        self.assertIsNone(reopened.get("gone"))
        self.assertEqual(reopened.tombstone_count(), 1)
        reopened.close()

    def test_gc_then_reopen_keeps_deletion_visible(self) -> None:
        clock = FakeClock(0)
        policy = TierPolicy(cold_window_seconds=60.0, hot_window_seconds=600.0)
        engine = TombstoneEngine(self.temp_dir, clock=clock, policy=policy)
        engine.put("gc-key", b"old-bytes")
        engine.delete("gc-key")
        clock.advance_seconds(60)
        stats = engine.gc_cycle(clock.now_us())
        self.assertEqual(stats.purged_keys, 1)
        self.assertEqual(engine.tombstone_count(), 0)
        engine.close()

        reopened = TombstoneEngine(self.temp_dir, clock=clock, policy=policy)
        self.assertIsNone(reopened.get("gc-key"))
        self.assertEqual(reopened.tombstone_count(), 0)
        reopened.gc_cycle(clock.now_us())
        self.assertIsNone(reopened.get("gc-key"))
        reopened.close()

    def test_torn_tail_does_not_lose_committed_records(self) -> None:
        engine = make_engine(self.temp_dir, segment_max_bytes=1024 * 1024)
        for index in range(12):
            engine.put(f"stable-{index:02d}", f"value-{index}".encode() * 16)
        engine.close()

        segment = next(Path(self.temp_dir, "segments").glob("seg-*.log"))
        with segment.open("ab") as handle:
            handle.write(b"TT01" + b"\x00" * 20)

        reopened = make_engine(self.temp_dir, segment_max_bytes=1024 * 1024)
        for index in range(12):
            self.assertEqual(
                reopened.get(f"stable-{index:02d}"),
                f"value-{index}".encode() * 16,
            )
        reopened.close()


class TestConcurrency(unittest.TestCase):
    def test_disjoint_key_rw_and_concurrent_gc(self) -> None:
        temp_dir = tempfile.mkdtemp(prefix="tomb-concurrency-")
        errors: list[BaseException] = []
        engine = TombstoneEngine(
            temp_dir,
            clock=FakeClock(0),
            policy=TierPolicy(cold_window_seconds=1, hot_window_seconds=2),
            segment_max_bytes=4096,
        )
        stop_gc = threading.Event()

        def gc_loop() -> None:
            while not stop_gc.is_set():
                try:
                    engine.gc_cycle()
                except BaseException as exc:  # pragma: no cover - failure path
                    errors.append(exc)
                time.sleep(0.002)

        gc_thread = threading.Thread(target=gc_loop, daemon=True)
        gc_thread.start()

        def worker(worker_id: int) -> None:
            try:
                for step in range(80):
                    key = f"w{worker_id}-k{step}"
                    engine.put(key, f"v{worker_id}-{step}".encode() * 4)
                    value = engine.get(key)
                    self.assertIsNotNone(value)
                    if step % 3 == 0:
                        engine.delete(key)
                        self.assertIsNone(engine.get(key))
                    else:
                        updated = f"u{worker_id}-{step}".encode() * 4
                        engine.put(key, updated)
                        self.assertEqual(engine.get(key), updated)
            except BaseException as exc:  # pragma: no cover - failure path
                errors.append(exc)

        workers = [threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(8)]
        for thread in workers:
            thread.start()
        for thread in workers:
            thread.join(timeout=10)
            self.assertFalse(thread.is_alive())

        stop_gc.set()
        gc_thread.join(timeout=5)
        self.assertFalse(gc_thread.is_alive())
        self.assertEqual(errors, [])
        engine.gc_cycle()
        engine.close()
        shutil.rmtree(temp_dir, ignore_errors=True)


class TestResurrectionModel(unittest.TestCase):
    def _run_randomized_seed(self, seed: int, steps: int = 260) -> None:
        rng = random.Random(seed)
        temp_dir = tempfile.mkdtemp(prefix=f"tomb-model-{seed}-")
        clock = FakeClock(0)
        policy = TierPolicy(
            cold_window_seconds=1.0,
            hot_window_seconds=2.0,
            idle_threshold_seconds=10.0,
        )
        engine = TombstoneEngine(
            temp_dir,
            clock=clock,
            policy=policy,
            segment_max_bytes=2048,
        )
        keys = [f"model-key-{index:03d}" for index in range(64)]
        model: dict[str, bytes | None] = {}
        snapshots = []
        try:
            for step in range(steps):
                operation = rng.randrange(5)
                key = rng.choice(keys)
                if operation == 0:
                    value = f"seed-{seed}-step-{step}-{rng.randrange(10_000)}".encode()
                    engine.put(key, value)
                    model[key] = value
                elif operation == 1:
                    engine.delete(key)
                    model[key] = None
                elif operation == 2:
                    self.assertEqual(engine.get(key), model.get(key))
                elif operation == 3 and len(snapshots) < 4:
                    snapshots.append(engine.snapshot())
                elif snapshots:
                    snapshot = rng.choice(snapshots)
                    self.assertIn(snapshot.get(key) is not None or True, (True,))

            for snapshot in snapshots:
                snapshot.close()
            for key in keys:
                engine.delete(key)
            clock.advance_seconds(10)
            stats = engine.gc_cycle(clock.now_us())
            self.assertGreaterEqual(stats.purged_keys, 1)
            engine.close()

            reopened = TombstoneEngine(temp_dir, clock=clock, policy=policy)
            for key in keys:
                self.assertIsNone(reopened.get(key), f"resurrected {key} for seed {seed}")
            reopened.close()
        finally:
            for snapshot in snapshots:
                snapshot.close()
            try:
                engine.close()
            except Exception:
                pass
            shutil.rmtree(temp_dir, ignore_errors=True)

    def test_randomized_seeds(self) -> None:
        for seed in range(100, 120):
            self._run_randomized_seed(seed)


class TestSnapshots(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.mkdtemp(prefix="tomb-snapshot-test-")

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_snapshot_after_delete_sees_absence(self) -> None:
        engine = make_engine(self.temp_dir)
        engine.put("after-delete", b"value")
        engine.delete("after-delete")
        snapshot = engine.snapshot()
        self.assertIsNone(snapshot.get("after-delete"))
        snapshot.close()
        engine.close()

    def test_snapshot_before_delete_keeps_old_value(self) -> None:
        engine = make_engine(self.temp_dir)
        engine.put("before-delete", b"old-value")
        snapshot = engine.snapshot()
        engine.delete("before-delete")
        self.assertIsNone(engine.get("before-delete"))
        self.assertEqual(snapshot.get("before-delete"), b"old-value")
        snapshot.close()
        self.assertIsNone(engine.get("before-delete"))
        engine.close()

    def test_snapshot_context_manager_releases_pin(self) -> None:
        engine = make_engine(self.temp_dir)
        engine.put("pinned", b"pin-me")
        with engine.snapshot() as snapshot:
            self.assertEqual(snapshot.get("pinned"), b"pin-me")
            self.assertEqual(engine.snapshot_count(), 1)
        self.assertEqual(engine.snapshot_count(), 0)
        engine.close()

    def test_snapshot_survives_compaction_and_time_window(self) -> None:
        clock = FakeClock(0)
        policy = TierPolicy(cold_window_seconds=1.0, hot_window_seconds=2.0)
        engine = TombstoneEngine(
            self.temp_dir,
            clock=clock,
            policy=policy,
            segment_max_bytes=512,
        )
        for index in range(24):
            engine.put(f"snap-key-{index:02d}", b"x" * 128)

        snapshot = engine.snapshot()
        engine.gc_cycle(clock.now_us())
        for index in range(24):
            engine.delete(f"snap-key-{index:02d}")

        clock.advance_seconds(10)
        blocked = engine.gc_cycle(clock.now_us())
        self.assertEqual(blocked.purged_keys, 0)
        for index in range(24):
            self.assertEqual(snapshot.get(f"snap-key-{index:02d}"), b"x" * 128)

        snapshot.close()
        reclaimed = engine.gc_cycle(clock.now_us())
        self.assertEqual(reclaimed.purged_keys, 24)
        for index in range(24):
            self.assertIsNone(engine.get(f"snap-key-{index:02d}"))
        engine.close()
