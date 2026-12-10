"""Small statistics helpers used by the deterministic workload model."""

from __future__ import annotations

from typing import Sequence


def percentile(values: Sequence[float], probability: float) -> float:
    """Linear-interpolated percentile (``probability`` in ``[0, 1]``)."""
    if not values:
        return 0.0
    ordered = sorted(float(value) for value in values)
    if len(ordered) == 1:
        return ordered[0]
    position = probability * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def ratio(numerator: float, denominator: float) -> float:
    if denominator <= 0:
        return 1.0 if numerator <= 0 else float("inf")
    return numerator / denominator


def summarize_latencies(values: Sequence[float]) -> dict[str, float]:
    return {
        "p50_ms": round(percentile(values, 0.50), 4),
        "p99_ms": round(percentile(values, 0.99), 4),
        "max_ms": round(max(values, default=0.0), 4),
        "mean_ms": round(sum(values) / len(values), 4) if values else 0.0,
    }
