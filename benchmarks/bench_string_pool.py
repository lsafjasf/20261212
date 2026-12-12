"""Benchmark: load + full resolution time and memory for StringPool.

Targets: load <= 4 s, RSS <= 512 MB, overhead vs raw text <= 15%.
"""

import json
import resource
import sys
import time

sys.path.insert(0, str(__file__).rsplit("/", 2)[0])

from string_pool import StringPool

N_ENTRIES = 300_000
DUPLICATE_EVERY = 10
REF_EVERY = 3
DANGLING_EVERY = 997


def rss_mb() -> float:
    with open("/proc/self/status") as fh:
        for line in fh:
            if line.startswith("VmRSS:"):
                return float(line.split()[1]) / 1024.0
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def build_dataset(n: int) -> dict:
    data = {}
    prev_text = "seed"
    for i in range(n):
        eid = f"e{i:07d}"
        if i and i % DUPLICATE_EVERY == 0:
            text = prev_text
        elif i >= 2 and i % REF_EVERY == 0:
            text = f"row {i}: ${{e{i - 1:07d}}} + ${{e{i - 2:07d}}}"
        elif i % DANGLING_EVERY == 0:
            text = f"row {i}: ${{ghost_{i}}}"
        else:
            text = f"row {i}: plain payload text {i * 7919}"
        data[eid] = text
        prev_text = text
    expected = {eid for eid, t in data.items() if "${ghost_" in t}
    return data, expected


def main() -> int:
    sys.setrecursionlimit(100_000)
    t0 = time.perf_counter()
    data, expected_dangling = build_dataset(N_ENTRIES)
    raw_bytes = sum(len(k) + len(v) for k, v in data.items())
    t1 = time.perf_counter()
    base_rss = rss_mb()

    pool = StringPool()
    pool.load(data)
    t2 = time.perf_counter()

    resolved = 0
    for eid in data:
        if pool.is_healthy(eid):
            pool.resolve(eid)
            resolved += 1
    t3 = time.perf_counter()

    peak_rss = max(rss_mb(), base_rss)
    raw_mb = raw_bytes / (1024 * 1024)
    pool_mb = peak_rss - base_rss
    overhead_pct = pool_mb * 1024 / raw_bytes * 100

    dangling = pool.dangling_references()

    result = {
        "entries": N_ENTRIES,
        "dataset_build_s": round(t1 - t0, 3),
        "load_s": round(t2 - t1, 3),
        "resolve_all_s": round(t3 - t2, 3),
        "total_pipeline_s": round(t3 - t1, 3),
        "raw_text_mb": round(raw_mb, 1),
        "process_growth_mb": round(pool_mb, 1),
        "overhead_vs_raw_pct": round(overhead_pct, 1),
        "peak_rss_mb": round(peak_rss, 1),
        "resolved_healthy": resolved,
        "dangling_entries": len(dangling),
        "expected_dangling_entries": len(expected_dangling),
    }
    print(json.dumps(result, indent=2))

    ok = (
        t2 - t1 <= 4.0
        and peak_rss <= 512.0
        and set(dangling) == expected_dangling
        and overhead_pct <= 15.0
    )
    print("BENCH", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
