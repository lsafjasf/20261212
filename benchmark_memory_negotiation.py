#!/usr/bin/env python3
"""Run the dynamic memory-negotiation acceptance benchmark.

Example:

    python3 benchmark_memory_negotiation.py \
        --requests 100000 --output artifacts/memory-negotiation-benchmark.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memory_negotiation.benchmark import BenchmarkConfig, run_benchmark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Dynamic memory limit negotiation SLO benchmark"
    )
    parser.add_argument("--requests", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=4007)
    parser.add_argument(
        "--profile", choices=("full", "smoke"), default="full"
    )
    parser.add_argument(
        "--impossible-rate", type=float, default=0.0004,
        help="Fraction of deterministic requests larger than the hard ceiling",
    )
    parser.add_argument("--concurrency-threads", type=int, default=16)
    parser.add_argument("--concurrency-iterations", type=int, default=250)
    parser.add_argument(
        "--output",
        default="artifacts/memory-negotiation-benchmark.json",
        help="JSON report path; use '-' for stdout",
    )
    parser.add_argument("--quick", action="store_true", help="Use a small smoke profile")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.quick:
        args.profile = "smoke"
        args.requests = min(args.requests, 2_000)
        args.concurrency_threads = 8
        args.concurrency_iterations = 40

    config = BenchmarkConfig(
        requests=args.requests,
        seed=args.seed,
        profile=args.profile,
        impossible_rate=args.impossible_rate,
        concurrency_threads=args.concurrency_threads,
        concurrency_iterations=args.concurrency_iterations,
    )
    report = run_benchmark(config)

    summary = {
        "passed": report["passed"],
        "acceptance": {
            key: report["acceptance"][key]
            for key in (
                "requests",
                "rejection_rate",
                "rejection_rate_limit",
                "total_rejected",
                "lost_confirmed_tasks",
                "hard_violations",
                "max_convergence_seconds",
                "max_pause_seconds",
                "passed",
            )
        },
        "scenarios": {
            key: report["scenarios"][key]
            for key in (
                "worst_convergence_seconds",
                "max_convergence_seconds",
                "max_pause_seconds",
                "restored_checkpoint_bytes",
                "passed",
            )
        },
        "concurrency": {
            key: report["concurrency"][key]
            for key in (
                "worker_threads",
                "operations",
                "elapsed_seconds",
                "error_count",
                "hard_violations",
                "passed",
            )
        },
    }
    encoded = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True)
    if args.output == "-":
        print(encoded)
    else:
        output_path = Path(args.output)
        if not output_path.is_absolute():
            output_path = ROOT / output_path
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(encoded + "\n", encoding="utf-8")
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        print(f"\nFull report written to {output_path}")

    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
