"""Batch pipelines.

    python -m commerce_streaming.batch backfill            # rebuild Silver and per-minute Gold, all dates
    python -m commerce_streaming.batch backfill --date 2026-12-09     # rebuild one day
    python -m commerce_streaming.batch gold_daily                     # daily business metrics from Silver

The backfill re-reads the raw Bronze data with the same transformations as the stream, but
without a watermark, so it also recovers events the stream dropped for arriving too late.
It replaces only the affected dates (Delta replaceWhere), so it can be re-run safely, then
rebuilds the per-minute Gold table from Silver so that it includes the recovered events.
Stop the streaming pipelines before running a backfill.
"""
from __future__ import annotations

import argparse
import json

from pyspark.sql import functions as F

from commerce_streaming import config
from commerce_streaming.pipelines import transforms
from commerce_streaming.pipelines.tables import create_tables
from commerce_streaming.spark_session import get_spark


def backfill(spark, date: str | None) -> dict:
    parsed = transforms.parse_events(spark.read.format("delta").load(config.BRONZE))
    valid = parsed.filter(F.col("rejection_reason").isNull()).dropDuplicates(["event_id"])
    if date:
        valid = valid.filter(F.col("event_date") == F.lit(date))
    rebuilt = transforms.to_silver(valid, "backfill")
    before = spark.read.format("delta").load(config.SILVER)
    before_count = before.filter(F.col("event_date") == F.lit(date)).count() if date else before.count()
    writer = rebuilt.write.format("delta").mode("overwrite")
    writer = writer.option("replaceWhere", f"event_date = '{date}'") if date else writer
    writer.save(config.SILVER)
    after = spark.read.format("delta").load(config.SILVER)
    transforms.minute_metrics(after).write.format("delta").mode("overwrite").save(config.GOLD_MINUTE)
    after_count = after.filter(F.col("event_date") == F.lit(date)).count() if date else after.count()
    return {"job": "backfill", "date": date or "all", "rows_before": before_count, "rows_after": after_count,
            "recovered": after_count - before_count,
            "duplicate_event_ids_after": after.count() - after.select("event_id").distinct().count()}


def gold_daily(spark) -> dict:
    daily = transforms.daily_metrics(spark.read.format("delta").load(config.SILVER))
    daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.GOLD_DAILY)
    rows = [r.asDict() for r in spark.read.format("delta").load(config.GOLD_DAILY).collect()]
    for r in rows:
        r["event_date"] = str(r["event_date"])
    return {"job": "gold_daily", "days": rows}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("job", choices=["backfill", "gold_daily"])
    parser.add_argument("--date", default=None, help="YYYY-MM-DD (backfill only)")
    args = parser.parse_args()
    spark = get_spark(f"batch-{args.job}", with_kafka=False)
    create_tables(spark)
    result = backfill(spark, args.date) if args.job == "backfill" else gold_daily(spark)
    config.METRICS_DIR.mkdir(parents=True, exist_ok=True)
    (config.METRICS_DIR / f"{args.job}.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    print(json.dumps(result, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
