"""Measure latency, throughput and data volumes.  Run after the stream has caught up:

    python -m commerce_streaming.measure

Latency = Silver write time minus Kafka message timestamp, for every event processed by the
stream (backfilled rows are excluded). Throughput comes from Spark's streaming progress.
Writes output/metrics/summary.json.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from commerce_streaming import config
from commerce_streaming.metrics_utils import read_jsonl, throughput_summary
from commerce_streaming.spark_session import get_spark


def main() -> None:
    spark = get_spark("measure", with_kafka=False)
    bronze = spark.read.format("delta").load(config.BRONZE)
    silver = spark.read.format("delta").load(config.SILVER)
    quarantine = spark.read.format("delta").load(config.QUARANTINE)

    streamed = silver.filter(F.col("ingest_mode") == "stream").withColumn(
        "latency_ms", (F.col("silver_ts").cast("double") - F.col("kafka_ts").cast("double")) * 1000)
    q = streamed.agg(
        F.count("*").alias("n"),
        F.expr("percentile_approx(latency_ms, array(0.5, 0.95, 0.99), 10000)").alias("p"),
        F.max("latency_ms").alias("max"),
    ).first()

    progress = read_jsonl(config.METRICS_DIR / "progress.jsonl")
    reasons = {r["rejection_reason"]: r["count"] for r in
               quarantine.groupBy("rejection_reason").count().collect()}
    silver_count = silver.count()
    summary = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "latency_kafka_to_silver_ms": {
            "events": q["n"],
            "p50": round(q["p"][0]) if q["p"] else None,
            "p95": round(q["p"][1]) if q["p"] else None,
            "p99": round(q["p"][2]) if q["p"] else None,
            "max": round(q["max"]) if q["max"] is not None else None,
        },
        "throughput": {name: throughput_summary(progress, name) for name in ("bronze", "silver")},
        "volumes": {
            "bronze_messages": bronze.count(),
            "silver_events": silver_count,
            "silver_unique_event_ids": silver.select("event_id").distinct().count(),
            "quarantined": sum(reasons.values()),
            "quarantine_reasons": reasons,
            "silver_by_type": {r["event_type"]: r["count"] for r in silver.groupBy("event_type").count().collect()},
        },
        "tables": {
            name: spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()["numFiles"]
            for name, path in [("bronze", config.BRONZE), ("silver", config.SILVER), ("quarantine", config.QUARANTINE)]
        },
    }
    config.METRICS_DIR.mkdir(parents=True, exist_ok=True)
    (config.METRICS_DIR / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
