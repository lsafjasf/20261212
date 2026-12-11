"""Throughput / memory benchmark for the replication pipeline.

Two configurations are measured back-to-back on the same machine:

* ``baseline``  - a single fan-out with no high-water coordination, which is
  the raw replication speed the pipeline builds upon.
* ``hwm``       - the full pipeline with bounded queues, per-replica acks and
  the concurrent high-water mark confirmation path.

The acceptance thresholds from the requirements are asserted at the end:
HWM throughput >= 60% of baseline, peak RSS <= 512 MB, 1M records in 10 min.
"""

from __future__ import annotations

import argparse
import gc
import resource
import shutil
import time

from replpipe.log import CommitLog
from replpipe.pipeline import ReplicationPipeline
from replpipe.replica import Replica


def peak_rss_mb() -> float:
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss_kb / 1024.0


def make_payload(index: int, size: int) -> bytes:
    marker = index.to_bytes(8, "little")
    return marker + b"x" * (size - 8)


def run_baseline(
    records: int,
    payload_size: int,
    queue_size: int,
    fsync: bool,
    workdir: str,
    replicas: int,
) -> dict[str, float]:
    """Same fan-out topology as the HWM run, minus HWM coordination."""
    leader = CommitLog(f"{workdir}/base-leader", fsync=fsync)
    followers = [
        Replica(
            f"base-r{i}",
            f"{workdir}/base-r{i}",
            queue_size=queue_size,
            fsync=fsync,
        )
        for i in range(replicas)
    ]
    start = time.perf_counter()
    for lsn in range(records):
        payload = make_payload(lsn, payload_size)
        leader.append(lsn, payload, fsync=fsync)
        for follower in followers:
            follower.offer(lsn, payload)
    for follower in followers:
        follower.drain(timeout=None)
    elapsed = time.perf_counter() - start
    for follower in followers:
        follower.close()
    leader.close()
    assert all(f.acked_lsn == records - 1 for f in followers)
    return {
        "elapsed_s": elapsed,
        "throughput_rps": records / elapsed,
        "peak_rss_mb": peak_rss_mb(),
    }


def run_hwm(
    records: int,
    payload_size: int,
    replicas: int,
    queue_size: int,
    fsync: bool,
    workdir: str,
) -> dict[str, float]:
    replica_dirs = {
        f"r{i}": f"{workdir}/hwm-r{i}" for i in range(replicas)
    }
    pipeline = ReplicationPipeline(
        f"{workdir}/hwm-leader",
        replica_dirs,
        queue_size=queue_size,
        fsync=fsync,
    )
    start = time.perf_counter()
    for lsn in range(records):
        pipeline.submit(make_payload(lsn, payload_size))
    final_hwm = pipeline.wait_until_durable(records - 1, timeout=None)
    elapsed = time.perf_counter() - start
    stats = pipeline.stats()
    replica_totals = [
        r.stats() for r in pipeline._replicas.values()
    ]
    pipeline.close()
    assert final_hwm == records - 1
    assert stats.duplicate_submissions == 0
    assert all(s.duplicates == 0 and s.committed == records for s in replica_totals)
    return {
        "elapsed_s": elapsed,
        "throughput_rps": records / elapsed,
        "peak_rss_mb": peak_rss_mb(),
        "final_hwm": final_hwm,
        "duplicate_submissions": stats.duplicate_submissions,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=1_000_000)
    parser.add_argument("--payload-size", type=int, default=256)
    parser.add_argument("--replicas", type=int, default=3)
    parser.add_argument("--queue-size", type=int, default=512)
    parser.add_argument("--no-fsync", action="store_true")
    parser.add_argument("--memory-limit-mb", type=int, default=512)
    parser.add_argument("--deadline-s", type=float, default=600.0)
    parser.add_argument(
        "--min-throughput-ratio", type=float, default=0.60,
        help="minimum HWM throughput as a fraction of baseline",
    )
    args = parser.parse_args()

    workdir = temp_workdir()
    print(
        f"records={args.records} payload={args.payload_size}B "
        f"replicas={args.replicas} queue={args.queue_size} "
        f"fsync={not args.no_fsync}",
        flush=True,
    )
    try:
        gc.collect()
        baseline = run_baseline(
            args.records,
            args.payload_size,
            args.queue_size,
            not args.no_fsync,
            workdir,
            args.replicas,
        )
        gc.collect()
        hwm = run_hwm(
            args.records,
            args.payload_size,
            args.replicas,
            args.queue_size,
            not args.no_fsync,
            workdir,
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    ratio = hwm["throughput_rps"] / baseline["throughput_rps"]
    print("\n=== results ===")
    print(
        f"baseline: {baseline['throughput_rps']:,.0f} rec/s "
        f"in {baseline['elapsed_s']:.2f}s"
    )
    print(
        f"hwm:      {hwm['throughput_rps']:,.0f} rec/s "
        f"in {hwm['elapsed_s']:.2f}s (hwm={hwm['final_hwm']})"
    )
    print(f"throughput ratio: {ratio:.2%} (min {args.min_throughput_ratio:.0%})")
    print(f"peak rss: {hwm['peak_rss_mb']:.1f} MB (limit {args.memory_limit_mb})")
    print(f"duplicate submissions: {hwm['duplicate_submissions']}")

    failures = []
    if ratio < args.min_throughput_ratio:
        failures.append("throughput below 60% of baseline")
    if hwm["peak_rss_mb"] > args.memory_limit_mb:
        failures.append("peak RSS exceeds 512 MB")
    if hwm["elapsed_s"] > args.deadline_s:
        failures.append("1M catch-up exceeded 10 minutes")
    if failures:
        print("\nFAIL:", "; ".join(failures))
        return 1
    print("\nPASS: all acceptance thresholds met")
    return 0


def temp_workdir() -> str:
    import tempfile

    return tempfile.mkdtemp(prefix="replpipe-bench-")


if __name__ == "__main__":
    raise SystemExit(main())
