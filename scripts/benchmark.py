#!/usr/bin/env python3
"""Run the two-domain handoff benchmark and write a JSON report."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from handoff.benchmark import BenchmarkConfig, run_benchmark, write_report


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        default=str(ROOT / "artifacts" / "benchmark.json"),
        help="JSON report output path",
    )
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Run a small fast smoke scenario instead of the 6000-task SLO run",
    )
    parser.add_argument("--seed", type=int, default=40018)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--handoff-interval", type=float, default=0.02)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.quick:
        config = BenchmarkConfig(
            tasks=300,
            workers_per_domain=max(1, args.workers),
            initial_backlog=100,
            stream_tasks=100,
            contraction_backlog=100,
            churn_iterations=3,
            handoff_interval_seconds=0.001,
            seed=args.seed,
        )
    else:
        config = BenchmarkConfig(
            workers_per_domain=args.workers,
            handoff_interval_seconds=args.handoff_interval,
            seed=args.seed,
        )

    report = run_benchmark(config)
    output = write_report(report, args.output)
    summary = {
        "output": str(output),
        "passed": report["passed"],
        "tasks": report["execution"]["submitted"],
        "unique_executed": report["execution"]["unique_executed"],
        "duplicates": report["execution"]["duplicate_task_ids"],
        "handoff_count": report["handoff"]["count"],
        "handoff_max_ms": round(report["handoff"]["max_duration_s"] * 1000, 4),
        "dispatch_p99_ms": report["latency_ms"]["dispatch_enqueue_to_claim"]["p99_ms"],
        "completion_p99_ms": report["latency_ms"]["completion_enqueue_to_complete"]["p99_ms"],
        "checks": report["checks"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
