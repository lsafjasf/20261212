#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import resource
import subprocess
import sys
import time
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from suffix_table import SuffixLookupTable, make_corpus  # noqa: E402

LOAD_LIMIT_SECONDS = 4.0
MEMORY_LIMIT_MIB = 320.0
OVERHEAD_LIMIT = 0.10


def peak_rss_mib() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def choose_queries(data: bytes, query_count: int, seed: int = 20261212) -> list[bytes]:
    import random

    rng = random.Random(seed)
    queries = [b"", b"a", b" ", b"alpha", b"suffix", b"terminator"]
    for _ in range(max(0, query_count - len(queries))):
        if not data:
            break
        position = rng.randrange(len(data))
        length = rng.randint(3, 12)
        queries.append(data[position : min(len(data), position + length)])
    return queries[:query_count]


def run_queries(table: SuffixLookupTable, queries: list[bytes]) -> dict[str, float | int]:
    started = time.perf_counter()
    result_count = 0
    validation_corruptions = 0
    latencies: list[float] = []
    for pattern in queries:
        query_started = time.perf_counter()
        result = table.lookup_interval(pattern, validate=True)
        latencies.append((time.perf_counter() - query_started) * 1000.0)
        result_count += len(result.starts)
        validation_corruptions += len(result.corruptions)
    elapsed = time.perf_counter() - started
    ordered = sorted(latencies)
    p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))] if ordered else 0.0
    return {
        "queries": len(queries),
        "result_records": result_count,
        "validation_corruptions": validation_corruptions,
        "query_total_seconds": round(elapsed, 6),
        "query_p50_ms": round(ordered[len(ordered) // 2], 4) if ordered else 0.0,
        "query_p95_ms": round(p95, 4),
    }


def build_phase(size: int, table_path: Path, query_count: int) -> dict[str, object]:
    corpus_started = time.perf_counter()
    data = make_corpus(size)
    corpus_seconds = time.perf_counter() - corpus_started

    build_started = time.perf_counter()
    table = SuffixLookupTable.build(data)
    build_seconds = time.perf_counter() - build_started

    save_started = time.perf_counter()
    table.save(table_path)
    save_seconds = time.perf_counter() - save_started
    build_peak_rss_mib = peak_rss_mib()

    queries = choose_queries(data, query_count)
    query_metrics = run_queries(table, queries)
    baseline_bytes = table.baseline_index_bytes()
    metadata_bytes = table.validation_metadata_bytes()
    return {
        "phase": "build",
        "size": size,
        "corpus_bytes": len(data),
        "corpus_seconds": round(corpus_seconds, 6),
        "build_sa_rank_seconds": round(build_seconds, 6),
        "save_seconds": round(save_seconds, 6),
        "table_path": str(table_path),
        "table_file_bytes": table_path.stat().st_size,
        "baseline_index_bytes": baseline_bytes,
        "validation_metadata_bytes": metadata_bytes,
        "validation_overhead_ratio": round(metadata_bytes / baseline_bytes, 6),
        "estimated_index_bytes": table.estimated_index_bytes(),
        "build_after_save_peak_rss_mib": round(build_peak_rss_mib, 3),
        "after_queries_peak_rss_mib": round(peak_rss_mib(), 3),
        "queries": query_metrics,
    }


def load_phase(table_path: Path, query_count: int) -> dict[str, object]:
    load_started = time.perf_counter()
    table = SuffixLookupTable.load(table_path)
    load_seconds = time.perf_counter() - load_started
    load_peak_rss_mib = peak_rss_mib()
    queries = choose_queries(table.text, query_count)
    query_metrics = run_queries(table, queries)
    after_query_peak_rss_mib = peak_rss_mib()
    baseline_bytes = table.baseline_index_bytes()
    metadata_bytes = table.validation_metadata_bytes()
    return {
        "phase": "load",
        "table_path": str(table_path),
        "rank_count": table.count,
        "load_seconds": round(load_seconds, 6),
        "load_after_load_peak_rss_mib": round(load_peak_rss_mib, 3),
        "after_queries_peak_rss_mib": round(after_query_peak_rss_mib, 3),
        "baseline_index_bytes": baseline_bytes,
        "validation_metadata_bytes": metadata_bytes,
        "validation_overhead_ratio": round(metadata_bytes / baseline_bytes, 6),
        "estimated_index_bytes": table.estimated_index_bytes(),
        "queries": query_metrics,
        "checks": {
            "load_under_4s": load_seconds <= LOAD_LIMIT_SECONDS,
            "memory_under_320mib": after_query_peak_rss_mib <= MEMORY_LIMIT_MIB,
            "validation_overhead_under_10pct": metadata_bytes / baseline_bytes <= OVERHEAD_LIMIT,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Suffix lookup table benchmark")
    parser.add_argument("--size", type=int, default=20000)
    parser.add_argument("--queries", type=int, default=50)
    parser.add_argument("--phase", choices=("all", "build", "load"), default="all")
    parser.add_argument("--table", type=Path, default=REPOSITORY_ROOT / "reports" / "suffix-table.slt")
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args()

    args.table.parent.mkdir(parents=True, exist_ok=True)
    if args.phase == "build":
        report = build_phase(args.size, args.table, args.queries)
    elif args.phase == "load":
        report = load_phase(args.table, args.queries)
    else:
        build_report = build_phase(args.size, args.table, args.queries)
        load_json = args.table.with_suffix(".load.json")
        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--phase",
            "load",
            "--table",
            str(args.table),
            "--queries",
            str(args.queries),
            "--json-out",
            str(load_json),
        ]
        subprocess.run(command, check=True, cwd=REPOSITORY_ROOT)
        load_report = json.loads(load_json.read_text()) if load_json.exists() else load_phase(args.table, args.queries)
        report = {"build": build_report, "load": load_report}
        checks = load_report["checks"]
        report["pass"] = all(checks.values())

    output = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True)
    if args.json_out:
        args.json_out.write_text(output + "\n")
    print(output)
    if args.phase == "all":
        return 0 if report.get("pass", False) else 1
    if args.phase == "load":
        return 0 if all(report["checks"].values()) else 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
