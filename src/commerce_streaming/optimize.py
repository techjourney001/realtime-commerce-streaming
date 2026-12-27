"""Compact the Silver table and measure the effect.  Run with the streaming pipelines stopped:

    python -m commerce_streaming.optimize

Streaming writes many small files (one set per micro-batch). OPTIMIZE ... ZORDER BY compacts
them and co-locates rows by user_id, so lookups for one user read far fewer files.
Each benchmark query runs 5 times; the median time is reported.
Writes output/metrics/optimize.json.
"""
from __future__ import annotations

import json
import statistics
import time

from commerce_streaming import config
from commerce_streaming.spark_session import get_spark

QUERIES = {
    "user_lookup": "SELECT count(*), sum(price * quantity) FROM delta.`{p}` WHERE user_id = '{user}'",
    "daily_revenue": "SELECT event_date, sum(price * quantity) FROM delta.`{p}` WHERE event_type = 'order' "
                     "GROUP BY event_date",
}


def benchmark(spark, user: str, runs: int = 5) -> dict:
    results = {}
    for name, sql in QUERIES.items():
        query = sql.format(p=config.SILVER, user=user)
        spark.sql(query).collect()                      # warm-up
        times = []
        for _ in range(runs):
            start = time.perf_counter()
            spark.sql(query).collect()
            times.append(time.perf_counter() - start)
        results[name] = round(statistics.median(times) * 1000)
    return results


def detail(spark) -> dict:
    d = spark.sql(f"DESCRIBE DETAIL delta.`{config.SILVER}`").first()
    return {"files": d["numFiles"], "size_mb": round(d["sizeInBytes"] / 1e6, 1)}


def main() -> None:
    spark = get_spark("optimize", with_kafka=False)
    user = spark.sql(f"SELECT user_id FROM delta.`{config.SILVER}` LIMIT 1").first()["user_id"]
    before = {**detail(spark), "query_ms": benchmark(spark, user)}
    spark.sql(f"OPTIMIZE delta.`{config.SILVER}` ZORDER BY (user_id)")
    after = {**detail(spark), "query_ms": benchmark(spark, user)}
    result = {
        "table": "silver.events",
        "before": before,
        "after": after,
        "file_reduction_pct": round(100 * (1 - after["files"] / before["files"]), 1) if before["files"] else None,
        "speedup_pct": {q: round(100 * (1 - after["query_ms"][q] / before["query_ms"][q]), 1)
                        for q in QUERIES if before["query_ms"][q]},
    }
    config.METRICS_DIR.mkdir(parents=True, exist_ok=True)
    (config.METRICS_DIR / "optimize.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
