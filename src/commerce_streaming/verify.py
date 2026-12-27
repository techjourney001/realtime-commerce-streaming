"""Verify data correctness against what the producer actually sent.  Run after each recovery test:

    python -m commerce_streaming.verify

Checks (using every manifest in output/manifest/):
  1. every message sent reached Bronze exactly once
  2. no duplicate event_id in Silver
  3. every valid normal and late event is in Silver (no data loss)
  4. nothing in Silver that wasn't sent as a valid event
  5. every malformed message is in quarantine, and nothing else is
  6. the per-minute Gold table counts every event in Silver (only if that stream has run)

Events missing from Silver may only be "too late" events, dropped by the watermark by design.
Wait for the streams to catch up first (python -m commerce_streaming.drain).
"""
from __future__ import annotations

import json
import sys
from collections import Counter
from datetime import datetime, timezone

from pyspark.sql import functions as F

from commerce_streaming import config
from commerce_streaming.metrics_utils import read_jsonl
from commerce_streaming.spark_session import get_spark


def main() -> None:
    manifests = sorted(p for p in config.MANIFEST_DIR.glob("*.jsonl"))
    sent = [row for p in manifests for row in read_jsonl(p)]
    kinds = Counter(r["kind"] for r in sent)
    expected_ids = {r["event_id"] for r in sent if r["kind"] in ("normal", "late")}
    too_late_ids = {r["event_id"] for r in sent if r["kind"] == "too_late"}
    valid_ids = expected_ids | too_late_ids

    spark = get_spark("verify", with_kafka=False)
    bronze_count = spark.read.format("delta").load(config.BRONZE).count()
    silver = spark.read.format("delta").load(config.SILVER)
    silver_ids = [r["event_id"] for r in silver.select("event_id").collect()]
    quarantine_count = spark.read.format("delta").load(config.QUARANTINE).count()
    gold_events = None
    if (config.CHECKPOINTS / "gold_minute").exists():
        gold_events = spark.read.format("delta").load(config.GOLD_MINUTE).agg(F.sum("events")).first()[0] or 0
    spark.stop()

    silver_set = set(silver_ids)
    missing = expected_ids - silver_set
    too_late_in_silver = len(too_late_ids & silver_set)
    checks = [
        ("bronze_exactly_once", bronze_count == len(sent), f"sent {len(sent):,}, bronze {bronze_count:,}"),
        ("silver_no_duplicates", len(silver_ids) == len(silver_set),
         f"{len(silver_ids) - len(silver_set):,} duplicate rows"),
        ("silver_no_data_loss", not missing, f"{len(missing):,} valid events missing"),
        ("silver_only_valid_events", silver_set <= valid_ids, f"{len(silver_set - valid_ids):,} unexpected events"),
        ("malformed_quarantined", quarantine_count == kinds["malformed"],
         f"sent {kinds['malformed']:,} malformed, quarantined {quarantine_count:,}"),
    ]
    if gold_events is not None:
        checks.append(("gold_counts_every_event", gold_events == len(silver_ids),
                       f"silver {len(silver_ids):,}, gold {gold_events:,}"))
    report = {
        "verified_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "messages_sent": len(sent), "sent_by_kind": dict(kinds),
        "duplicates_removed": kinds["duplicate"],
        "too_late_sent": len(too_late_ids), "too_late_in_silver": too_late_in_silver,
        "too_late_dropped": len(too_late_ids) - too_late_in_silver,
        "checks": [{"check": c, "passed": ok, "detail": d} for c, ok, d in checks],
        "all_passed": all(ok for _, ok, _ in checks),
    }
    for c, ok, d in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {c}: {d}")
    print(f"Too-late events: {report['too_late_dropped']:,} dropped by watermark, "
          f"{too_late_in_silver:,} in Silver (recovered by backfill or arrived before the watermark advanced)")
    config.METRICS_DIR.mkdir(parents=True, exist_ok=True)
    (config.METRICS_DIR / "verify.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    sys.exit(0 if report["all_passed"] else 1)


if __name__ == "__main__":
    main()
