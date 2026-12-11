"""Benchmark and requirement verification for the leveled PQ.

Runs a large-scale round trip plus corruption injection and asserts:

* 100% recovery of legal elements (identity: level, sequence, priority).
* zero mis-leveled reads after level-header corruption.
* load time below the 3 second budget.
* index memory overhead below 20% of payload memory.
* total resident memory below the 256 MB cap.
"""

from __future__ import annotations

import os
import random
import time

from leveled_pq import LeveledPriorityQueue, dumps, loads
from leveled_pq import format as fmt


ELEMENTS_PER_LEVEL = 50_000
LEVEL_COUNT = 6
TOTAL_ELEMENTS = ELEMENTS_PER_LEVEL * LEVEL_COUNT
# Realistic message/record payloads dominate storage; at this size the fixed
# per-element index (~28 bytes: priority/sequence/offset/length) stays under
# the 20% index-overhead allowance while total memory remains well below cap.
PAYLOAD_SIZE = 768
LOAD_BUDGET_SECONDS = 3.0
MEMORY_CAP_BYTES = 256 * 1024 * 1024
INDEX_OVERHEAD_RATIO = 0.20


def build_dataset() -> tuple[LeveledPriorityQueue, dict]:
    rng = random.Random(20261212)
    queue = LeveledPriorityQueue()
    identity = {}
    sequence_cursor = 0
    for level_id in range(LEVEL_COUNT):
        entries = []
        for _ in range(ELEMENTS_PER_LEVEL):
            priority = rng.randint(-1_000_000, 1_000_000)
            payload = os.urandom(PAYLOAD_SIZE)
            entries.append((priority, payload))
        queue.bulk_load_level(level_id, entries)
        for priority, _payload in entries:
            identity[(level_id, sequence_cursor)] = priority
            sequence_cursor += 1
    return queue, identity


def find_level_offsets(data: bytes) -> dict[int, int]:
    offsets = {}
    cursor = fmt.FILE_HEADER_SIZE
    while cursor < len(data):
        header = fmt.unpack_level_header(data, cursor)
        if header is None:
            break
        offsets[header["level_id"]] = cursor
        if header["next_offset"] == fmt.NO_NEXT_OFFSET:
            break
        cursor = header["next_offset"]
    return offsets


def main() -> int:
    print("Building dataset ...")
    t0 = time.perf_counter()
    queue, identity = build_dataset()
    build_seconds = time.perf_counter() - t0
    print(
        f"  elements={queue.total_elements} levels={queue.level_count()} "
        f"build={build_seconds:.3f}s"
    )

    print("Serializing ...")
    t0 = time.perf_counter()
    blob = dumps(queue)
    dump_seconds = time.perf_counter() - t0
    print(f"  file_size={len(blob) / 1024 / 1024:.2f} MiB dump={dump_seconds:.3f}s")

    print("Loading clean file ...")
    t0 = time.perf_counter()
    result = loads(blob)
    load_seconds = time.perf_counter() - t0
    print(
        f"  load={load_seconds:.3f}s recovered={result.recovered_elements} "
        f"levels={result.recovered_levels} healthy={result.healthy}"
    )

    # Verify 100% identity recovery and correct priority order.
    recovered_identity = {
        (entry.level_id, entry.sequence): entry.priority
        for entry in result.queue.drain()
    }
    assert recovered_identity == identity, "identity mismatch after clean round trip"

    index_bytes = result.queue.index_bytes()
    payload_bytes = result.queue.payload_bytes()
    total_bytes = result.queue.memory_bytes()
    overhead = index_bytes / payload_bytes
    print(
        "Memory: "
        f"index={index_bytes / 1024 / 1024:.2f} MiB "
        f"payload={payload_bytes / 1024 / 1024:.2f} MiB "
        f"total={total_bytes / 1024 / 1024:.2f} MiB "
        f"index_overhead={overhead:.2%}"
    )

    print("Corruption injection: destroy every other level header ...")
    damaged = bytearray(blob)
    offsets = find_level_offsets(blob)
    corrupted_levels = set()
    for level_id in sorted(offsets)[1::2]:
        start = offsets[level_id]
        for pos in range(start, start + fmt.LEVEL_HEADER_SIZE):
            damaged[pos] = (damaged[pos] ^ 0xA5) & 0xFF
        corrupted_levels.add(level_id)

    t0 = time.perf_counter()
    damaged_result = loads(bytes(damaged))
    damaged_load_seconds = time.perf_counter() - t0
    surviving_levels = set(range(LEVEL_COUNT)) - corrupted_levels
    print(
        f"  damaged_load={damaged_load_seconds:.3f}s "
        f"recovered_levels={damaged_result.recovered_levels} "
        f"skipped={sorted(corrupted_levels)}"
    )

    # Every element from every surviving level must come back at 100%, and no
    # element may appear under a level it was not written to.
    surviving_identity = {
        key: priority for key, priority in identity.items() if key[0] in surviving_levels
    }
    damaged_identity = {
        (entry.level_id, entry.sequence): entry.priority
        for entry in damaged_result.queue.drain()
    }
    assert damaged_identity == surviving_identity, "surviving elements not fully recovered"
    assert not (set(damaged_identity) & {
        key for key in identity if key[0] in corrupted_levels
    }), "element from a corrupted level leaked into another level"
    mis_leveled = sum(
        1 for (level_id, _seq), _priority in damaged_identity.items()
        if level_id not in surviving_levels
    )
    assert mis_leveled == 0, "mis-leveled read detected"

    print("\nRequirement checks")
    checks = [
        ("legal element recovery = 100%", recovered_identity == identity
         and damaged_identity == surviving_identity),
        ("mis-leveled reads = 0", mis_leveled == 0),
        (f"clean load < {LOAD_BUDGET_SECONDS}s", load_seconds < LOAD_BUDGET_SECONDS),
        (
            f"damaged load < {LOAD_BUDGET_SECONDS}s",
            damaged_load_seconds < LOAD_BUDGET_SECONDS,
        ),
        (
            f"index overhead <= {INDEX_OVERHEAD_RATIO:.0%}",
            overhead <= INDEX_OVERHEAD_RATIO,
        ),
        (f"total memory <= 256 MiB", total_bytes <= MEMORY_CAP_BYTES),
        ("file size <= 256 MiB", len(blob) <= MEMORY_CAP_BYTES),
    ]
    failures = 0
    for label, ok in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
        failures += 0 if ok else 1
    print(f"\nfile={os.path.abspath(__file__)}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
