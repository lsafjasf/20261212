from __future__ import annotations

import math
from collections.abc import Sequence


def percentile(values: Sequence[float], quantile: float) -> float:
    """Return an interpolated percentile for nonnegative sample values."""
    if not values:
        return 0.0
    if not 0.0 <= quantile <= 1.0:
        raise ValueError("quantile must be between 0 and 1")

    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]

    position = (len(ordered) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def summarize_ms(values: Sequence[float]) -> dict[str, float | int]:
    """Summarize millisecond latency samples."""
    if not values:
        return {
            "count": 0,
            "samples": 0,
            "min_ms": 0.0,
            "p50_ms": 0.0,
            "p95_ms": 0.0,
            "p99_ms": 0.0,
            "max_ms": 0.0,
            "avg_ms": 0.0,
        }

    return {
        "count": len(values),
        "samples": len(values),
        "min_ms": min(values),
        "p50_ms": percentile(values, 0.50),
        "p95_ms": percentile(values, 0.95),
        "p99_ms": percentile(values, 0.99),
        "max_ms": max(values),
        "avg_ms": sum(values) / len(values),
    }
