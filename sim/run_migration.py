"""Run all volume migration SLO checks and write a JSON verification report.

Usage::

    python3 -m sim.run_migration
    python3 -m sim.run_migration --skip-real-fs
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from sim.real_scale import run_real_filesystem_scale
from sim.scale import run_scale_simulation


REPORT_PATH = (
    Path(__file__).resolve().parents[1]
    / "artifacts"
    / "volume-migration-report.json"
)


def build_report(include_real_fs: bool = True) -> dict:
    scale = run_scale_simulation()
    real_fs = run_real_filesystem_scale() if include_real_fs else None
    passed = scale["passed"] and (real_fs is None or real_fs["passed"])
    return {
        "task": "container-volume-two-orchestration-store-migration",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "requirements": {
            "wrong_mounts": 0,
            "double_writes": 0,
            "switch_max_ms": 9_000,
            "volume_count": 10_000,
            "migration_deadline_s": 480,
            "query_p99_max_ms": 80,
            "temporary_metadata_max_mib": 128,
        },
        "passed": passed,
        "deterministic_scale": scale,
        "real_filesystem_scale": real_fs,
    }


def print_report(report: dict) -> None:
    scale = report["deterministic_scale"]
    schedule = scale["copy_schedule"]
    cutover = scale["cutover"]
    query = scale["mount_query"]
    http_query = scale["mount_query_http_loopback"]
    metadata = scale["temporary_metadata"]

    print("=" * 72)
    print("容器卷双编排存储逐步迁移：SLO 验证")
    print("=" * 72)
    print(f"总体结果: {'PASS' if report['passed'] else 'FAIL'}")
    print(
        f"[{'PASS' if schedule['passed'] else 'FAIL'}] 万卷复制调度: "
        f"observed={schedule['makespan_s']}s, "
        f"worst_bound={schedule['worst_case_bound_s']}s, deadline=480s"
    )
    print(
        f"[{'PASS' if cutover['all_passed'] else 'FAIL'}] 域切换: "
        f"domains={cutover['domain_count']}, "
        f"max_modeled={cutover['max_modeled_s']}s, "
        f"max_planning_worst={cutover['max_worst_case_planning_s']}s, "
        f"budget=9s"
    )
    print(
        f"[{'PASS' if query['passed'] else 'FAIL'}] 挂载查询: "
        f"samples={query['samples']}, p99={query['p99_ms']}ms, "
        f"p95={query['p95_ms']}ms, limit=80ms"
    )
    print(
        f"[{'PASS' if http_query['passed'] else 'FAIL'}] HTTP 回环查询: "
        f"samples={http_query['samples']}, p99={http_query['p99_ms']}ms, "
        f"p95={http_query['p95_ms']}ms, limit=80ms"
    )
    print(
        f"[{'PASS' if metadata['passed'] else 'FAIL'}] 临时元数据: "
        f"{metadata['mib']} MiB / 128 MiB "
        f"({metadata['bytes']} bytes, events={metadata['event_count']})"
    )
    for name, ok in scale["invariants"].items():
        print(f"  [{'PASS' if ok else 'FAIL'}] invariant: {name}")

    real = report.get("real_filesystem_scale")
    if real is not None:
        print("-" * 72)
        print(
            f"[{'PASS' if real['passed'] else 'FAIL'}] 真实文件系统万卷: "
            f"copy+verify={real['copy_and_verify_wall_s']}s, "
            f"post_audit_mismatches={real['post_audit_mismatches']}, "
            f"max_switch_wall={real['max_switch_wall_ms']}ms, "
            f"real_query_p99={real['query']['p99_ms']}ms"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--skip-real-fs",
        action="store_true",
        help="skip the slower real 10k-directory filesystem exercise",
    )
    args = parser.parse_args(argv)

    report = build_report(include_real_fs=not args.skip_real_fs)
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    print_report(report)
    print(f"\n报告已写入: {REPORT_PATH.relative_to(Path.cwd())}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
