"""Small pure-Python helpers for metrics (no Spark needed, so they're easy to unit test)."""
from __future__ import annotations

import json
import math
from pathlib import Path


def percentile(values: list[float], p: float) -> float | None:
    """Percentile with linear interpolation (same method as numpy's default)."""
    if not values:
        return None
    s = sorted(values)
    k = (len(s) - 1) * p / 100
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def median(values: list[float]) -> float | None:
    return percentile(values, 50)


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def throughput_summary(progress: list[dict], query: str) -> dict:
    """Throughput from Spark streaming progress records for one query.

    Only batches that actually processed data count, so idle batches don't drag the numbers down.
    """
    busy = [p for p in progress if p["name"] == query and p.get("numInputRows", 0) > 0
            and p.get("processedRowsPerSecond")]
    rates = [p["processedRowsPerSecond"] for p in busy]
    return {
        "batches_with_data": len(busy),
        "rows_processed": sum(p["numInputRows"] for p in busy),
        "median_rows_per_sec": round(median(rates), 1) if rates else None,
        "p90_rows_per_sec": round(percentile(rates, 90), 1) if rates else None,
        "max_rows_per_sec": round(max(rates), 1) if rates else None,
        "median_batch_ms": median([p["batchDurationMs"] for p in busy]) if busy else None,
    }
