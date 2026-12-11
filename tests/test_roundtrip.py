import io
import os
import random
import tempfile
import unittest

from leveled_pq import LeveledPriorityQueue, dumps, dump, loads, load, LoadOptions
from leveled_pq import format as fmt


def build_queue(levels=4, per_level=50, seed=1234):
    rng = random.Random(seed)
    queue = LeveledPriorityQueue()
    expected = {}
    for level_id in range(levels):
        for _ in range(per_level):
            priority = rng.randint(-10_000, 10_000)
            payload = f"L{level_id}-{rng.randint(0, 1 << 20)}".encode()
            sequence = queue.push_level(level_id, priority, payload)
            expected[(level_id, sequence)] = (priority, payload)
    return queue, expected


class RoundTripTest(unittest.TestCase):
    def test_bytes_roundtrip_preserves_all_elements(self):
        queue, expected = build_queue()
        result = loads(dumps(queue))
        self.assertTrue(result.healthy, result.errors)
        self.assertEqual(result.recovered_elements, len(expected))
        self.assertEqual(result.recovered_levels, queue.level_count())
        seen = {
            (e.level_id, e.sequence): (e.priority, e.payload)
            for e in result.queue.drain()
        }
        self.assertEqual(seen, expected)

    def test_file_object_roundtrip(self):
        queue, expected = build_queue(levels=2, per_level=10)
        buffer = io.BytesIO()
        dump(queue, buffer)
        buffer.seek(0)
        result = load(buffer)
        seen = {
            (e.level_id, e.sequence): (e.priority, e.payload)
            for e in result.queue.drain()
        }
        self.assertEqual(seen, expected)

    def test_on_disk_file_roundtrip(self):
        queue, _ = build_queue(levels=3, per_level=7)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "queue.lpq")
            with open(path, "wb") as handle:
                dump(queue, handle)
            with open(path, "rb") as handle:
                result = load(handle)
        self.assertTrue(result.healthy)
        self.assertEqual(result.recovered_elements, 21)

    def test_empty_queue_roundtrip(self):
        result = loads(dumps(LeveledPriorityQueue()))
        self.assertTrue(result.healthy)
        self.assertEqual(result.recovered_elements, 0)
        self.assertTrue(result.queue.is_empty())

    def test_strict_mode_accepts_clean_file(self):
        queue, _ = build_queue(levels=2, per_level=4)
        result = loads(dumps(queue), LoadOptions(strict=True))
        self.assertTrue(result.healthy)

    def test_priority_order_preserved_after_load(self):
        queue, _ = build_queue(levels=5, per_level=20, seed=99)
        result = loads(dumps(queue))
        keys = [(e.priority, e.sequence) for e in result.queue.drain()]
        self.assertEqual(keys, sorted(keys))

    def test_format_magic_and_version(self):
        data = dumps(LeveledPriorityQueue())
        self.assertTrue(data.startswith(fmt.MAGIC))
        header = fmt.unpack_file_header(data)
        self.assertEqual(header["version"], fmt.FORMAT_VERSION)


if __name__ == "__main__":
    unittest.main()
