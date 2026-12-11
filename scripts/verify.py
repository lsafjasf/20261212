#!/usr/bin/env python3
"""Run unit tests and the SLO benchmark, then write verification artifacts."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = ROOT / "artifacts"
BENCHMARK_JSON = ARTIFACTS / "benchmark.json"
VERIFICATION_JSON = ARTIFACTS / "verification.json"
VERIFICATION_MD = ARTIFACTS / "verification.md"
UNITTEST_LOG = ARTIFACTS / "unittest.log"
BENCHMARK_LOG = ARTIFACTS / "benchmark.log"


def run_command(command: list[str], log_path: Path) -> int:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.run(
            command,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
    return process.returncode


def test_summary(log_path: Path, returncode: int) -> dict[str, Any]:
    text = log_path.read_text(encoding="utf-8", errors="ignore") if log_path.exists() else ""
    match = re.search(r"^Ran\s+(\d+)\s+tests?\s+in\s+([0-9.]+)s", text, re.MULTILINE)
    return {
        "returncode": returncode,
        "passed": returncode == 0,
        "tests_run": int(match.group(1)) if match else None,
        "duration_s": float(match.group(2)) if match else None,
        "log": str(log_path.relative_to(ROOT)),
    }


def load_benchmark() -> dict[str, Any]:
    if not BENCHMARK_JSON.exists():
        return {"passed": False, "checks": {"benchmark_report_missing": False}}
    return json.loads(BENCHMARK_JSON.read_text(encoding="utf-8"))


def render_markdown(
    generated_at: str, tests: dict[str, Any], report: dict[str, Any]
) -> str:
    checks = report.get("checks", {})
    execution = report.get("execution", {})
    handoff = report.get("handoff", {})
    latency = report.get("latency_ms", {})
    dispatch = latency.get("dispatch_enqueue_to_claim", {})
    completion = latency.get("completion_enqueue_to_complete", {})
    low = latency.get("low_priority_dispatch", {})
    simulation = report.get("low_priority_deadline_simulation", {})
    parameters = report.get("parameters", {})
    lost = execution.get("submitted", 0) - execution.get("unique_executed", 0)

    def ms(value: Any, digits: int = 3) -> str:
        return f"{float(value):.{digits}f}" if isinstance(value, (int, float)) else "n/a"

    lines = [
        "# 4-0018 调度域移交验证",
        "",
        f"- 生成时间（UTC）：{generated_at}",
        f"- 自动化测试：{'PASS' if tests['passed'] else 'FAIL'}"
        + (f"（{tests['tests_run']} 个测试）" if tests.get("tests_run") else ""),
        f"- SLO 压测：{'PASS' if report.get('passed') else 'FAIL'}",
        "",
        "## 硬性契约",
        "",
        "| 契约 | 实测 | 判定 |",
        "| --- | --- | --- |",
        f"| 任务丢失 | {lost} | "
        f"{'PASS' if checks.get('zero_task_loss') else 'FAIL'} |",
        f"| 重复执行 | {len(execution.get('duplicate_task_ids', {}))} 个任务重复，"
        f"总执行 {execution.get('total_executions', 0)} 次 | "
        f"{'PASS' if checks.get('zero_duplicate_execution') else 'FAIL'} |",
        f"| 移交预算 | 最大 {ms(handoff.get('max_duration_s', 0) * 1000)} ms / "
        f"{handoff.get('budget_s', 5.0) * 1000:.0f} ms | "
        f"{'PASS' if checks.get('handoff_within_5_seconds') else 'FAIL'} |",
        f"| 领取延迟 p99 | {ms(dispatch.get('p99_ms'))} ms / 150 ms | "
        f"{'PASS' if checks.get('dispatch_p99_within_150_ms') else 'FAIL'} |",
        f"| 完成延迟 p99 | {ms(completion.get('p99_ms'))} ms / 150 ms | "
        f"{'PASS' if checks.get('completion_p99_within_150_ms') else 'FAIL'} |",
        f"| 低优 10s 边界（确定性仿真） | {simulation.get('max_low_priority_wait_s', 'n/a')} s | "
        f"{'PASS' if checks.get('deterministic_low_deadline_passed') else 'FAIL'} |",
        "",
        "## 压测概览",
        "",
        f"- 参数：`{json.dumps(parameters, ensure_ascii=False, sort_keys=True)}`",
        f"- 墙钟：{report.get('wall_seconds', 'n/a')} s；"
        f"吞吐：{report.get('throughput_tasks_per_second', 'n/a')} tasks/s",
        f"- 移交次数：{handoff.get('count', 0)}；"
        f"移交 p99：{ms(handoff.get('p99_duration_ms'))} ms",
        f"- 领取延迟 p50/p95/p99/max："
        f"{ms(dispatch.get('p50_ms'))}/{ms(dispatch.get('p95_ms'))}/"
        f"{ms(dispatch.get('p99_ms'))}/{ms(dispatch.get('max_ms'))} ms",
        f"- 低优实测最大等待：{ms(low.get('max_ms'), 3)} ms",
        "",
        "## 检查项",
        "",
    ]
    for name, passed in checks.items():
        lines.append(f"- [{'x' if passed else ' '}] `{name}`")
    if handoff.get("errors"):
        lines.extend(["", "## 错误", "", *[f"- {error}" for error in handoff["errors"]]])
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    generated_at = datetime.now(timezone.utc).isoformat()

    tests_returncode = run_command(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
        UNITTEST_LOG,
    )
    tests = test_summary(UNITTEST_LOG, tests_returncode)

    benchmark_returncode = run_command(
        [sys.executable, str(ROOT / "scripts" / "benchmark.py"), "--output", str(BENCHMARK_JSON)],
        BENCHMARK_LOG,
    )
    report = load_benchmark()
    benchmark_passed = benchmark_returncode == 0 and bool(report.get("passed"))

    verification = {
        "uid": "4-0018",
        "generated_at_utc": generated_at,
        "tests_returncode": tests_returncode,
        "benchmark_returncode": benchmark_returncode,
        "tests_passed": tests["passed"],
        "benchmark_passed": benchmark_passed,
        "tests": tests,
        "benchmark_report": "artifacts/benchmark.json",
        "report": report,
    }
    VERIFICATION_JSON.write_text(
        json.dumps(verification, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    VERIFICATION_MD.write_text(
        render_markdown(generated_at, tests, report), encoding="utf-8"
    )

    print(f"tests: {'PASS' if tests['passed'] else 'FAIL'} ({tests.get('tests_run')} tests)")
    print(f"benchmark: {'PASS' if benchmark_passed else 'FAIL'}")
    print(f"wrote {VERIFICATION_JSON.relative_to(ROOT)} and {VERIFICATION_MD.relative_to(ROOT)}")
    if not tests["passed"]:
        print(f"see {UNITTEST_LOG.relative_to(ROOT)}", file=sys.stderr)
    if not benchmark_passed:
        print(f"see {BENCHMARK_LOG.relative_to(ROOT)}", file=sys.stderr)
    return 0 if tests["passed"] and benchmark_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
