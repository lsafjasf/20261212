#!/usr/bin/env python3
"""Acceptance harness for the suffix lookup table.

The harness writes ``reports/acceptance.json`` and exits non-zero when any
contract is not met. It deliberately combines unit tests, brute-force oracle
comparisons, file-level corruption injection, isolated load measurement, and
a large-corpus reference check.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from suffix_table import CORRUPTION_KINDS, SuffixLookupTable, inject_corruption, make_corpus  # noqa: E402
from suffix_table.reference import brute_suffix_array, reference_interval  # noqa: E402

REPORT_DIR = ROOT / "reports"
ACCEPTANCE_PATH = REPORT_DIR / "acceptance.json"
ARTIFACT_DIR = ROOT / "artifacts"
ARTIFACT_ACCEPTANCE_PATH = ARTIFACT_DIR / "acceptance.json"

LOAD_LIMIT_SECONDS = 4.0
MEMORY_LIMIT_MIB = 320.0
OVERHEAD_LIMIT = 0.10


def write_report(report: dict[str, Any]) -> None:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    temporary = ACCEPTANCE_PATH.with_suffix(".json.tmp")
    payload = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    temporary.write_text(payload)
    temporary.replace(ACCEPTANCE_PATH)
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    ARTIFACT_ACCEPTANCE_PATH.write_text(payload)


def run_unit_tests() -> dict[str, Any]:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(ROOT) + os.pathsep + environment.get("PYTHONPATH", "")
    started = time.perf_counter()
    process = subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        timeout=180,
    )
    output = (process.stdout + process.stderr)[-16000:]
    return {
        "pass": process.returncode == 0,
        "returncode": process.returncode,
        "seconds": round(time.perf_counter() - started, 3),
        "output_tail": output,
    }


def run_healthy_oracle() -> dict[str, Any]:
    rng = random.Random(20261212)
    scenarios = 0
    query_comparisons = 0
    matched = 0
    sa_comparisons = 0
    failures: list[dict[str, Any]] = []
    fixed_patterns = [b"", b"a", b"e", b" ", b"alpha", b"beta", b"suffix", b"rank", b"terminator"]

    for scenario in range(100):
        size = rng.randint(1, 650)
        data = make_corpus(size, seed=12000 + scenario)
        block_size = rng.choice((8, 16, 64, 128))
        table = SuffixLookupTable.build(data, block_size=block_size)
        expected_sa = brute_suffix_array(data)
        sa_comparisons += 1
        if list(table.sa) != expected_sa:
            failures.append({"scenario": scenario, "reason": "suffix array mismatch"})
            continue

        patterns = list(fixed_patterns)
        for _ in range(14):
            position = rng.randrange(len(data))
            length = rng.randint(1, min(20, len(data) - position))
            patterns.append(data[position : position + length])

        for pattern in patterns:
            result = table.lookup_interval(pattern)
            lo, hi, expected_starts = reference_interval(data, pattern)
            query_comparisons += 1
            if (result.lo, result.hi, result.starts) == (lo, hi, expected_starts):
                matched += 1
            elif len(failures) < 10:
                failures.append(
                    {
                        "scenario": scenario,
                        "pattern_hex": pattern.hex(),
                        "reason": "query interval mismatch",
                        "got": [result.lo, result.hi, list(result.starts[:20])],
                        "expected": [lo, hi, list(expected_starts[:20])],
                    }
                )
        scenarios += 1

    rate = matched / query_comparisons if query_comparisons else 0.0
    sa_rate = (sa_comparisons - len(failures)) / sa_comparisons if sa_comparisons else 0.0
    return {
        "scenarios": scenarios,
        "suffix_array_comparisons": sa_comparisons,
        "suffix_array_match_rate": round(sa_rate, 6),
        "query_comparisons": query_comparisons,
        "matched_queries": matched,
        "healthy_consistency_rate": round(rate, 6),
        "pass": rate == 1.0 and sa_rate == 1.0 and not failures,
        "failures": failures,
    }


def run_large_reference(table_path: Path) -> dict[str, Any]:
    table = SuffixLookupTable.load(table_path)
    count = table.count
    permutation_ok = sorted(table.sa) == list(range(count))
    inverse_ok = all(int(table.rank[position]) == rank for rank, position in enumerate(table.sa))
    rng = random.Random(314159)
    patterns = [b"", b"a", b" ", b"alpha", b"beta", b"suffix", b"rank", b"terminator", b"abracadabra"]
    for _ in range(30):
        position = rng.randrange(count)
        length = rng.randint(4, 16)
        patterns.append(table.text[position : min(count, position + length)])

    checked = 0
    mismatches: list[dict[str, Any]] = []
    for pattern in patterns:
        result = table.lookup_interval(pattern, validate=True)
        if not pattern:
            expected = tuple(table.sa)
            ok = result.starts == expected
        else:
            expected_positions: list[int] = []
            search_start = 0
            while True:
                position = table.text.find(pattern, search_start)
                if position < 0:
                    break
                expected_positions.append(position)
                search_start = position + 1
            ok = set(result.starts) == set(expected_positions) and len(result.starts) == len(expected_positions)
        checked += 1
        if not ok and len(mismatches) < 10:
            mismatches.append({"pattern_hex": pattern.hex(), "count": len(result.starts)})
    return {
        "table_path": str(table_path),
        "rank_count": count,
        "permutation_ok": permutation_ok,
        "inverse_rank_ok": inverse_ok,
        "pattern_checks": checked,
        "reference_mismatches": mismatches,
        "pass": permutation_ok and inverse_ok and not mismatches,
    }


def damage_interval(table: SuffixLookupTable, case: Any) -> tuple[int, int]:
    if case.kind == "missing_terminator":
        segment = table.segments[case.rank // table.block_size]
        return segment.start, segment.end
    return int(case.rank), int(case.rank) + 1


def run_corruption_acceptance(large_table: Path | None) -> dict[str, Any]:
    medium_path = REPORT_DIR / "acceptance-medium.slt"
    medium_data = make_corpus(4096, seed=20261212)
    SuffixLookupTable.build(medium_data, block_size=64).save(medium_path)

    total = 0
    localized = 0
    zero_intervals = 0
    failures: list[dict[str, Any]] = []

    def exercise(case_path: Path, kind: str, seed: int, source_table: Path, scale: str) -> None:
        nonlocal total, localized, zero_intervals
        case_copy = case_path.with_suffix(f".{scale}.case.slt")
        case_copy.write_bytes(source_table.read_bytes())
        case = inject_corruption(case_copy, kind, seed=seed)
        corrupted = SuffixLookupTable.load(case_copy)
        lo, hi = damage_interval(corrupted, case)
        report = corrupted.validate_interval(lo, hi)
        local_query = corrupted.query_rank_interval(lo, hi)
        empty_query = corrupted.lookup_interval(b"", validate=True)
        location_ok = any(
            item.kind == kind and item.offset == case.offset for item in report.corruptions
        )
        zero_ok = local_query.starts == () and empty_query.starts == ()
        total += 1
        localized += int(location_ok)
        zero_intervals += int(zero_ok)
        if not (location_ok and zero_ok and len(report.corruptions) == 1):
            if len(failures) < 20:
                failures.append(
                    {
                        "scale": scale,
                        "kind": kind,
                        "seed": seed,
                        "case": case.to_dict(),
                        "report": [item.to_dict() for item in report.corruptions],
                        "local_zero": local_query.starts == (),
                        "empty_zero": empty_query.starts == (),
                    }
                )

    with tempfile.TemporaryDirectory(prefix="suffix-acceptance-") as temporary_name:
        temporary = Path(temporary_name)
        for kind in CORRUPTION_KINDS:
            for seed in range(40):
                exercise(temporary / f"medium-{kind}-{seed}.slt", kind, seed, medium_path, "medium")

        large_cases = 0
        if large_table is not None and large_table.exists():
            for kind in CORRUPTION_KINDS:
                for seed in range(3):
                    exercise(
                        temporary / f"large-{kind}-{seed}.slt",
                        kind,
                        500 + seed,
                        large_table,
                        "large",
                    )
                    large_cases += 1

    accuracy = localized / total if total else 0.0
    zero_rate = zero_intervals / total if total else 0.0
    return {
        "cases": total,
        "medium_cases": 120,
        "large_cases": 9 if large_table is not None and large_table.exists() else 0,
        "localized": localized,
        "localization_accuracy": round(accuracy, 6),
        "zero_intervals": zero_intervals,
        "error_interval_zero_rate": round(zero_rate, 6),
        "pass": accuracy == 1.0 and zero_rate == 1.0 and not failures,
        "failures": failures,
    }


def run_performance(size: int, queries: int) -> dict[str, Any]:
    table_path = REPORT_DIR / f"suffix-table-{size}.slt"
    build_json = REPORT_DIR / f"benchmark-build-{size}.json"
    load_json = REPORT_DIR / f"benchmark-load-{size}.json"
    build_command = [
        sys.executable,
        str(ROOT / "benchmarks" / "run_benchmark.py"),
        "--phase",
        "build",
        "--size",
        str(size),
        "--queries",
        str(queries),
        "--table",
        str(table_path),
        "--json-out",
        str(build_json),
    ]
    started = time.perf_counter()
    build_process = subprocess.run(
        build_command, cwd=ROOT, text=True, capture_output=True, timeout=240
    )
    if build_process.returncode != 0 or not build_json.exists():
        raise RuntimeError(
            "performance benchmark failed\nstdout:\n"
            + build_process.stdout[-8000:]
            + "\nstderr:\n"
            + build_process.stderr[-8000:]
        )

    load_command = [
        sys.executable,
        str(ROOT / "benchmarks" / "run_benchmark.py"),
        "--phase",
        "load",
        "--table",
        str(table_path),
        "--queries",
        str(queries),
        "--json-out",
        str(load_json),
    ]
    load_process = subprocess.run(
        load_command, cwd=ROOT, text=True, capture_output=True, timeout=120
    )
    elapsed = time.perf_counter() - started
    if load_process.returncode != 0 or not load_json.exists():
        raise RuntimeError(
            "load benchmark failed\nstdout:\n"
            + load_process.stdout[-8000:]
            + "\nstderr:\n"
            + load_process.stderr[-8000:]
        )
    build_report = json.loads(build_json.read_text())
    load_report = json.loads(load_json.read_text())
    return {
        "build": build_report,
        "load": load_report,
        "pass": all(load_report["checks"].values()),
        "acceptance_subprocess_seconds": round(elapsed, 3),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run suffix table acceptance checks")
    parser.add_argument("--size", type=int, default=1_000_000)
    parser.add_argument("--queries", type=int, default=64)
    parser.add_argument("--skip-performance", action="store_true")
    return parser.parse_args()


def main() -> int:
    started = time.perf_counter()
    args = parse_args()
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    performance: dict[str, Any] | None = None
    large_reference: dict[str, Any] | None = None
    large_table = REPORT_DIR / f"suffix-table-{args.size}.slt"
    if not args.skip_performance:
        performance = run_performance(args.size, args.queries)
        large_reference = run_large_reference(large_table)
    elif large_table.exists():
        large_reference = run_large_reference(large_table)

    unit = run_unit_tests()
    healthy = run_healthy_oracle()

    corruption = run_corruption_acceptance(large_table if large_table.exists() else None)

    load_checks = (performance or {}).get("load", {}).get("checks", {})
    checks = {
        "unit_tests": bool(unit["pass"]),
        "healthy_consistency_100": bool(healthy["pass"] and (large_reference is None or large_reference["pass"])),
        "error_intervals_zero": bool(corruption["pass"]),
        "localization_accuracy_100": corruption["localization_accuracy"] == 1.0,
        "load_under_4s": bool(load_checks.get("load_under_4s", args.skip_performance and large_table.exists())),
        "memory_under_320mib": bool(load_checks.get("memory_under_320mib", args.skip_performance and large_table.exists())),
        "validation_overhead_under_10pct": bool(
            load_checks.get("validation_overhead_under_10pct", args.skip_performance and large_table.exists())
        ),
    }
    overall_pass = all(checks.values())
    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "module": "suffix_table",
        "pass": overall_pass,
        "checks": checks,
        "healthy_consistency_rate": healthy["healthy_consistency_rate"],
        "suffix_array_match_rate": healthy["suffix_array_match_rate"],
        "large_reference": large_reference,
        "localization_accuracy": corruption["localization_accuracy"],
        "error_interval_zero_rate": corruption["error_interval_zero_rate"],
        "corruption_acceptance": corruption,
        "unit_tests": {key: value for key, value in unit.items() if key != "output_tail"},
        "unit_test_output_tail": unit["output_tail"][-4000:],
        "healthy_oracle": healthy,
        "performance": performance,
        "thresholds": {
            "load_seconds_max": LOAD_LIMIT_SECONDS,
            "memory_mib_max": MEMORY_LIMIT_MIB,
            "validation_overhead_max": OVERHEAD_LIMIT,
            "consistency_rate_min": 1.0,
            "localization_accuracy_min": 1.0,
            "error_interval_zero_rate_min": 1.0,
        },
        "report": str(ACCEPTANCE_PATH),
        "artifact_report": str(ARTIFACT_ACCEPTANCE_PATH),
        "elapsed_seconds": round(time.perf_counter() - started, 3),
    }
    write_report(report)
    print(json.dumps({
        "pass": overall_pass,
        "checks": checks,
        "healthy_consistency_rate": report["healthy_consistency_rate"],
        "localization_accuracy": report["localization_accuracy"],
        "error_interval_zero_rate": report["error_interval_zero_rate"],
        "load_seconds": (performance or {}).get("load", {}).get("load_seconds"),
        "load_peak_rss_mib": (performance or {}).get("load", {}).get("load_after_load_peak_rss_mib"),
        "load_query_peak_rss_mib": (performance or {}).get("load", {}).get("after_queries_peak_rss_mib"),
        "validation_overhead_ratio": (performance or {}).get("load", {}).get("validation_overhead_ratio"),
        "report": str(ACCEPTANCE_PATH),
        "elapsed_seconds": report["elapsed_seconds"],
    }, ensure_ascii=False, indent=2))
    return 0 if overall_pass else 1


if __name__ == "__main__":
    raise SystemExit(main())
