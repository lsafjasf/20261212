"""Loopback HTTP benchmark for the mount query endpoint."""

from __future__ import annotations

import http.client
import random
import time

from volume_migration.catalog import QueryBenchmark, percentile
from volume_migration.query_server import start_query_server


def benchmark_http_queries(
    catalog,
    volume_ids: list[str] | tuple[str, ...],
    samples: int = 2_000,
    seed: int = 20261215,
) -> QueryBenchmark:
    if not volume_ids:
        raise ValueError("volume_ids is empty")
    server = start_query_server(catalog)
    host, port = server.server_address
    connection = http.client.HTTPConnection(host, port, timeout=5)
    rng = random.Random(seed)
    latencies_ms: list[float] = []
    try:
        for _ in range(samples):
            volume_id = rng.choice(volume_ids)
            started = time.perf_counter_ns()
            connection.request(
                "GET",
                f"/mounts/{volume_id}",
                headers={"Connection": "keep-alive"},
            )
            response = connection.getresponse()
            body = response.read()
            if response.status != 200:
                raise RuntimeError(
                    f"HTTP query failed {response.status}: {body[:200]!r}"
                )
            latencies_ms.append((time.perf_counter_ns() - started) / 1_000_000.0)
    finally:
        connection.close()
        server.shutdown()
        server.server_close()

    latencies_ms.sort()
    p99 = percentile(latencies_ms, 0.99)
    return QueryBenchmark(
        samples=samples,
        p50_ms=percentile(latencies_ms, 0.50),
        p95_ms=percentile(latencies_ms, 0.95),
        p99_ms=p99,
        max_ms=latencies_ms[-1],
        passed=p99 <= 80.0,
    )
