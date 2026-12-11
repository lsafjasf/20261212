"""Command line entry point: ``python -m tombstone_tier check|bench``."""

from __future__ import annotations

import argparse
import sys

from .scenario import P99_BUDGET_MS, render_report, run_query_benchmark, run_scenario


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tombstone_tier",
        description="Tiered tombstone expiration storage verification.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    check = subparsers.add_parser("check", help="run the full SLO scenario")
    check.add_argument("--json-out", default=None, help="write JSON report here")
    check.add_argument(
        "--no-p99",
        action="store_true",
        help="skip the 40,000-read p99 benchmark for a fast smoke run",
    )

    bench = subparsers.add_parser("bench", help="run the query latency benchmark")
    bench.add_argument("--samples", type=int, default=40_000)
    bench.add_argument("--keys", type=int, default=2_000)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "check":
        report = run_scenario(json_out=args.json_out, run_p99=not args.no_p99)
        print(render_report(report))
        if args.json_out:
            print(f"\nJSON report written to {args.json_out}")
        return 0 if report.passed else 1

    result = run_query_benchmark(samples=args.samples, key_count=args.keys)
    print(
        f"query latency: p50={result.p50_ms:.4f}ms "
        f"p99={result.p99_ms:.4f}ms max={result.max_ms:.3f}ms "
        f"({len(result.samples_ns)} reads, budget {P99_BUDGET_MS:.1f}ms)"
    )
    return 0 if result.p99_ms <= P99_BUDGET_MS else 1


if __name__ == "__main__":
    sys.exit(main())
