"""Start the streaming pipelines and record their progress for monitoring.

    python -m commerce_streaming.run_streaming                       # bronze, silver and gold_minute
    python -m commerce_streaming.run_streaming --pipelines bronze    # any subset

Progress (rows, rows/sec, batch duration) is written every few seconds to
output/metrics/progress.jsonl. The Spark UI is at http://localhost:4040.
"""
from __future__ import annotations

import argparse
import json
import threading
import time
from datetime import datetime, timezone

from commerce_streaming import config
from commerce_streaming.admin import ensure_topic
from commerce_streaming.pipelines import streaming
from commerce_streaming.pipelines.tables import create_tables
from commerce_streaming.spark_session import get_spark

STARTERS = {
    "bronze": streaming.start_bronze,
    "silver": streaming.start_silver,
    "gold_minute": streaming.start_gold_minute,
}


def monitor(spark, stop: threading.Event, interval: float = 5.0) -> None:
    config.METRICS_DIR.mkdir(parents=True, exist_ok=True)
    path = config.METRICS_DIR / "progress.jsonl"
    seen = set()
    while not stop.is_set():
        with path.open("a", encoding="utf-8") as f:
            for q in spark.streams.active:
                for p in q.recentProgress:
                    key = (p["name"], p["batchId"], p["timestamp"])
                    if key in seen:
                        continue
                    seen.add(key)
                    f.write(json.dumps({
                        "name": p["name"], "batchId": p["batchId"], "timestamp": p["timestamp"],
                        "numInputRows": p["numInputRows"],
                        "inputRowsPerSecond": p.get("inputRowsPerSecond"),
                        "processedRowsPerSecond": p.get("processedRowsPerSecond"),
                        "batchDurationMs": p.get("batchDuration") or p["durationMs"].get("triggerExecution"),
                    }) + "\n")
        stop.wait(interval)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipelines", default="bronze,silver,gold_minute")
    args = parser.parse_args()

    ensure_topic()
    spark = get_spark("commerce-streaming")
    create_tables(spark)
    for name in args.pipelines.split(","):
        result = STARTERS[name.strip()](spark)
        started = result if isinstance(result, list) else [result]
        print(f"{datetime.now(timezone.utc):%H:%M:%S} started {', '.join(q.name for q in started)}")

    stop = threading.Event()
    threading.Thread(target=monitor, args=(spark, stop), daemon=True).start()
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping...")
    finally:
        stop.set()
        time.sleep(1)
        for q in spark.streams.active:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
