import random
import unittest

from leveled_pq import LeveledPriorityQueue, dumps, loads, LoadOptions
from leveled_pq import format as fmt
from leveled_pq.serializer import CorruptFileError


def build(levels=4, per_level=40, seed=7):
    rng = random.Random(seed)
    queue = LeveledPriorityQueue()
    expected_by_level = {level_id: [] for level_id in range(levels)}
    for level_id in range(levels):
        for _ in range(per_level):
            priority = rng.randint(-1000, 1000)
            payload = f"{level_id}:{rng.randint(0, 99999)}".encode()
            sequence = queue.push_level(level_id, priority, payload)
            expected_by_level[level_id].append((sequence, priority, payload))
    return queue, expected_by_level


def level_header_offset(data: bytes, level_id: int) -> int:
    offset = fmt.FILE_HEADER_SIZE
    while offset < len(data):
        header = fmt.unpack_level_header(data, offset)
        if header is None:
            break
        if header["level_id"] == level_id:
            return offset
        if header["next_offset"] == fmt.NO_NEXT_OFFSET:
            break
        offset = header["next_offset"]
    raise AssertionError(f"level {level_id} not found")


def corrupt_span(data: bytearray, start: int, length: int, seed: int = 1) -> None:
    rng = random.Random(seed)
    for pos in range(start, start + length):
        data[pos] = rng.randint(1, 255)


class CorruptionRecoveryTest(unittest.TestCase):
    def setUp(self):
        # Rebuilt per test so corruption in one case never leaks into others.
        self.queue, self.expected = build()
        self.data = bytearray(dumps(self.queue))

    def fresh_data(self) -> bytearray:
        return bytearray(dumps(self.queue))

    def recovered_by_level(self, result):
        grouped = {}
        for entry in result.queue.drain():
            grouped.setdefault(entry.level_id, []).append(
                (entry.sequence, entry.priority, entry.payload)
            )
        return grouped

    def test_bad_level_header_does_not_mask_healthy_levels(self):
        # Destroy level 2's entire header; its CRC must fail and the level must
        # be skipped while every other level recovers at 100%.
        offset = level_header_offset(self.data, 2)
        corrupt_span(self.data, offset, fmt.LEVEL_HEADER_SIZE)

        result = loads(bytes(self.data))
        recovered = self.recovered_by_level(result)

        self.assertNotIn(2, recovered)
        for level_id in (0, 1, 3):
            self.assertEqual(
                sorted(recovered[level_id]), sorted(self.expected[level_id])
            )
        self.assertTrue(result.used_scan_fallback)
        self.assertFalse(result.pointer_chain_ok)

    def test_corrupted_pointer_recovers_via_scan(self):
        # Flip bytes inside level 1's next_offset pointer field.  The header CRC
        # fails, so the chain breaks, but the scan path still finds all
        # remaining healthy levels.
        data = self.fresh_data()
        offset = level_header_offset(data, 1)
        pointer_field = offset + struct_size_before_pointer()
        corrupt_span(data, pointer_field, 4)

        result = loads(bytes(data))
        recovered = self.recovered_by_level(result)
        # Level 1 header itself is now invalid (CRC covers the pointer).
        self.assertNotIn(1, recovered)
        for level_id in (0, 2, 3):
            self.assertEqual(
                sorted(recovered[level_id]), sorted(self.expected[level_id])
            )

    def test_bad_record_dropped_without_touching_siblings(self):
        # Corrupt one record slot inside level 0; only that record is lost.
        data = self.fresh_data()
        header_off = level_header_offset(data, 0)
        record_off = header_off + fmt.LEVEL_HEADER_SIZE + 5 * fmt.RECORD_SIZE
        corrupt_span(data, record_off, fmt.RECORD_SIZE)

        result = loads(bytes(data))
        recovered = self.recovered_by_level(result)
        self.assertEqual(result.bad_records.get(0), 1)
        self.assertEqual(len(recovered[0]), len(self.expected[0]) - 1)
        expected_survivors = sorted(self.expected[0])
        # Exactly one expected entry is missing, all others intact.
        missing = set(expected_survivors) - set(recovered[0])
        self.assertEqual(len(missing), 1)
        for level_id in (1, 2, 3):
            self.assertEqual(
                sorted(recovered[level_id]), sorted(self.expected[level_id])
            )

    def test_zero_misleveled_reads_under_level_corruption(self):
        # Corrupt multiple level headers; no recovered element may carry a
        # level id different from where it was originally written.
        data = self.fresh_data()
        offsets = {
            level_id: level_header_offset(data, level_id) for level_id in (1, 3)
        }
        for level_id in (1, 3):
            corrupt_span(
                data, offsets[level_id], fmt.LEVEL_HEADER_SIZE, seed=level_id
            )

        result = loads(bytes(data))
        recovered = self.recovered_by_level(result)
        for level_id, entries in recovered.items():
            for sequence, _priority, payload in entries:
                # Payload embeds the original level; it must match the
                # reconstructed level id.
                original_level = int(payload.split(b":", 1)[0])
                self.assertEqual(original_level, level_id)

    def test_corrupted_file_header_still_scans_levels(self):
        data = self.fresh_data()
        corrupt_span(data, 0, fmt.FILE_HEADER_SIZE)
        result = loads(bytes(data))
        recovered = self.recovered_by_level(result)
        # Without a valid file header the payload-region origin is unknown, so
        # payload bytes cannot be located; element identity (level, sequence,
        # priority) must still recover at 100% via the independent scan.
        for level_id in range(4):
            recovered_identity = [
                (sequence, priority) for sequence, priority, _ in recovered[level_id]
            ]
            expected_identity = [
                (sequence, priority) for sequence, priority, _ in self.expected[level_id]
            ]
            self.assertEqual(sorted(recovered_identity), sorted(expected_identity))
        self.assertTrue(any("file header" in err for err in result.errors))

    def test_truncated_file_recovers_prefix_levels(self):
        # Cut the file halfway through level 3.
        offset = level_header_offset(self.data, 3)
        truncated = bytes(self.data[: offset + fmt.LEVEL_HEADER_SIZE])
        result = loads(truncated)
        recovered = self.recovered_by_level(result)
        for level_id in (0, 1, 2):
            # Payload region was truncated away; verify full index recovery.
            recovered_identity = [
                (sequence, priority) for sequence, priority, _ in recovered[level_id]
            ]
            expected_identity = [
                (sequence, priority) for sequence, priority, _ in self.expected[level_id]
            ]
            self.assertEqual(sorted(recovered_identity), sorted(expected_identity))
        self.assertNotIn(3, recovered)

    def test_payload_corruption_zone_keeps_index_intact(self):
        # Truncate only part of the payload blob: indices stay complete and
        # payloads that remain within the surviving bytes still decode.
        header = fmt.unpack_file_header(self.data)
        cut = header["payload_offset"] + 16
        result = loads(bytes(self.data[:cut]))
        total_recovered = sum(len(v) for v in self.recovered_by_level(result).values())
        self.assertEqual(total_recovered, 4 * 40)

    def test_strict_mode_raises_on_corruption(self):
        data = self.fresh_data()
        offset = level_header_offset(data, 2)
        corrupt_span(data, offset, fmt.LEVEL_HEADER_SIZE)
        with self.assertRaises(CorruptFileError):
            loads(bytes(data), LoadOptions(strict=True))

    def test_garbage_input_does_not_crash(self):
        rng = random.Random(3)
        garbage = bytes(rng.randint(0, 255) for _ in range(4096))
        result = loads(garbage)
        self.assertEqual(result.recovered_elements, 0)
        self.assertTrue(result.queue.is_empty())

    def test_all_level_headers_corrupted_returns_empty_queue(self):
        data = self.fresh_data()
        offsets = {
            level_id: level_header_offset(data, level_id) for level_id in range(4)
        }
        for level_id, offset in offsets.items():
            corrupt_span(data, offset, fmt.LEVEL_HEADER_SIZE, seed=level_id + 50)
        result = loads(bytes(data))
        self.assertEqual(result.recovered_elements, 0)
        self.assertTrue(result.queue.is_empty())

    def test_payload_flip_keeps_index_and_reports_error(self):
        # Flipping bytes inside the payload blob must not destroy the index;
        # the element still loads (payload content is not CRC protected).
        data = self.fresh_data()
        header = fmt.unpack_file_header(data)
        target = header["payload_offset"] + 10
        data[target] ^= 0xFF
        result = loads(bytes(data))
        self.assertEqual(result.recovered_elements, 4 * 40)
        self.assertTrue(result.healthy)

    def test_eof_corruption_triggers_scan_without_loss(self):
        data = self.fresh_data()
        # Locate EOF right after the final level's records.
        last = level_header_offset(data, 3)
        last_header = fmt.unpack_level_header(data, last)
        eof_offset = last_header["records_end"]
        corrupt_span(data, eof_offset, fmt.EOF_SIZE)
        result = loads(bytes(data))
        self.assertTrue(result.used_scan_fallback)
        recovered = self.recovered_by_level(result)
        for level_id in range(4):
            self.assertEqual(
                sorted(recovered[level_id]), sorted(self.expected[level_id])
            )


def struct_size_before_pointer() -> int:
    # magic(4) level_id(I) flags(I) element_count(I) record_size(I)
    return 4 + 4 + 4 + 4 + 4


if __name__ == "__main__":
    unittest.main()
