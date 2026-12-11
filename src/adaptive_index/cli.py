from __future__ import annotations

import argparse
import json
from dataclasses import asdict

from .config import PriorityConfig
from .simulation import LoadPhase, Workload, simulate


def _workload_for(name: str) -> Workload:
    if name == "balanced":
        return Workload(
            duration_s=600,
            foreground_rate=350,
            initial_index_backlog=900_000,
        )
    if name == "burst":
        return Workload(
            duration_s=300,
            foreground_rate=260,
            initial_index_backlog=500_000,
            phases=(LoadPhase(30, 60, 480),),
        )
    if name == "starvation":
        return Workload(
            duration_s=650,
            foreground_rate=500,
            initial_index_backlog=500_000,
        )
    if name == "backlog-cap":
        return Workload(
            duration_s=60,
            foreground_rate=350,
            initial_index_backlog=1_500_000,
            index_arrival_rate=2_000,
        )
    raise ValueError(f"unknown scenario: {name}")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Simulate dynamic priority for foreground writes and indexing."
    )
    parser.add_argument(
        "--scenario",
        choices=("balanced", "burst", "starvation", "backlog-cap"),
        default="balanced",
    )
    parser.add_argument("--json", action="store_true", help="emit JSON")
    parser.add_argument(
        "--check",
        action="store_true",
        help="exit 2 when p99, catch-up, backlog, or pause constraints fail",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    config = PriorityConfig()
    result = simulate(config, _workload_for(args.scenario))

    if args.json:
        print(json.dumps(asdict(result), indent=2, sort_keys=True))
    else:
        _print_report(args.scenario, result)

    checks = (
        result.p99_ok,
        result.catchup_ok,
        result.backlog_ok,
        result.pause_ok,
    )
    return 2 if args.check and not all(checks) else 0


def _print_report(scenario: str, result) -> None:
    print(f"scenario: {scenario}")
    print(
        f"write p99: {result.write_p99_ms:.2f} ms "
        f"(SLO {result.write_p99_slo_ms:.0f} ms, "
        f"{result.p99_breaches} breaches)"
    )
    print(
        f"index catch-up: {result.index_throughput_per_s:.1f} items/s "
        f"({result.index_ratio_of_baseline:.1%} of baseline, "
        f"floor {result.index_rate_floor:.1f} items/s)"
    )
    print(
        f"index backlog: max {result.max_backlog:,} "
        f"(limit {result.backlog_limit:,}), "
        f"{result.remaining_backlog:,} remaining, "
        f"{result.index_rejected:,} rejected"
    )
    print(
        f"max index pause: {result.max_index_pause_s:.3f} s "
        f"(limit {result.max_index_pause_limit_s:.0f} s)"
    )
    modes = ", ".join(
        f"{name}={seconds:.1f}s"
        for name, seconds in sorted(result.mode_seconds.items())
    )
    print(f"modes: {modes}")


if __name__ == "__main__":
    raise SystemExit(main())
