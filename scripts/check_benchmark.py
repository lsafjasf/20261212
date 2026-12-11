#!/usr/bin/env python3
import json
import sys
from pathlib import Path


def main() -> int:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "artifacts/benchmark.json")
    report = json.loads(path.read_text(encoding="utf-8"))

    failures = []
    correctness = report.get("correctness", {})
    latency = report.get("latency", {})
    scan = report.get("scan", {})
    memory = report.get("memory", {})

    if report.get("all_pass") is not True:
        failures.append(f"report all_pass={report.get('all_pass')}: {report.get('failures')}")
    if correctness.get("existing_misses") != 0 or not correctness.get("zero_miss_pass"):
        failures.append("existing-key misses are not zero")
    if latency.get("existing_misses") != 0:
        failures.append("latency sample had existing-key misses")
    if correctness.get("observed_fpr", 1.0) >= 0.03:
        failures.append(f"observed FPR {correctness.get('observed_fpr'):.6f} >= 0.03")
    if latency.get("p999_ms", float("inf")) > 70.0:
        failures.append(f"p999 latency {latency.get('p999_ms')} > 70 ms")
    if latency.get("max_ms", float("inf")) > 70.0:
        failures.append(f"max latency {latency.get('max_ms')} > 70 ms")
    if memory.get("filter_bytes", float("inf")) > memory.get("limit_bytes", 0):
        failures.append("filter memory exceeds limit")
    if scan.get("throughput_ratio", 0.0) < 0.80:
        failures.append(f"scan ratio {scan.get('throughput_ratio')} < 0.80")

    print(
        "benchmark gate: "
        f"existing_misses={correctness.get('existing_misses')} "
        f"observed_fpr={correctness.get('observed_fpr'):.4%} "
        f"p999_ms={latency.get('p999_ms'):.4f} "
        f"max_ms={latency.get('max_ms'):.4f} "
        f"memory_mib={memory.get('filter_mib'):.2f}/{memory.get('limit_mib')} "
        f"scan_ratio={scan.get('throughput_ratio'):.4f}"
    )
    if failures:
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        return 1
    print("PASS: all LSM range-filter SLO gates")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
