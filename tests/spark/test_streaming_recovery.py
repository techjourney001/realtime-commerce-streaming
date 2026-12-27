"""Recovery tests: the real streaming pipelines run on a temporary Delta lakehouse, without Kafka.

Messages are written straight to Bronze, so each test controls exactly what arrives in which micro-batch.
tests/recovery/run_scenario.py covers the Kafka side by killing real containers.
"""
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from commerce_streaming import batch, config, drain  # noqa: E402
from commerce_streaming.pipelines import streaming, tables  # noqa: E402
from commerce_streaming.spark_session import get_spark  # noqa: E402

NOW = datetime(2026, 12, 9, 12, 0, 30, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    s = get_spark("recovery-tests", with_kafka=False)
    yield s
    s.stop()


@pytest.fixture
def lakehouse(spark, tmp_path, monkeypatch):
    """Point every table and checkpoint at an empty temporary folder."""
    root = Path(tmp_path.as_posix())
    for name in ("BRONZE", "SILVER", "QUARANTINE", "GOLD_MINUTE", "GOLD_DAILY"):
        monkeypatch.setattr(config, name, (root / name.lower()).as_posix())
    monkeypatch.setattr(config, "CHECKPOINTS", root / "_checkpoints")
    monkeypatch.setattr(config, "TRIGGER", "0 seconds")
    tables.create_tables(spark)
    yield root
    for q in spark.streams.active:
        q.stop()


def event(event_id: str, minutes_ago: float = 0, **changes) -> str:
    ts = (NOW - timedelta(minutes=minutes_ago)).isoformat(timespec="milliseconds")
    return json.dumps({"event_id": event_id, "event_type": "page_view", "user_id": "U1", "session_id": "S1",
                       "event_time": ts, **changes})


def arrive(spark, *messages: str) -> None:
    """One Bronze commit, as the Kafka stream would write it."""
    rows = [json.dumps({"raw_value": m, "kafka_ts": NOW.isoformat(), "bronze_ts": NOW.isoformat()}) for m in messages]
    path = Path(config.BRONZE).parent / "incoming.json"
    path.write_text("\n".join(rows), encoding="utf-8")
    (spark.read.schema(tables.BRONZE_SCHEMA).json(path.as_posix()).coalesce(1)
     .write.format("delta").mode("append").save(config.BRONZE))


def run(spark, start) -> None:
    """Start a pipeline, let it process everything available, then stop it."""
    started = start(spark)
    queries = started if isinstance(started, list) else [started]
    for q in queries:
        q.processAllAvailable()
    for q in queries:
        q.stop()


def crash_before_commit(name: str) -> None:
    """Leave the checkpoint as a crash would: the last batch wrote its data but was never marked as done."""
    commits = config.CHECKPOINTS / name / "commits"
    last = max(int(p.name) for p in commits.iterdir() if p.name.isdigit())
    (commits / str(last)).unlink()
    (commits / f".{last}.crc").unlink(missing_ok=True)


def ids(spark, path: str) -> Counter:
    return Counter(r["event_id"] for r in spark.read.format("delta").load(path).select("event_id").collect())


def gold_events(spark) -> int:
    return spark.read.format("delta").load(config.GOLD_MINUTE).agg(F.sum("events")).first()[0]


def test_batch_replayed_after_a_crash_is_not_written_twice(spark, lakehouse):
    arrive(spark, event("a"), event("b"))
    run(spark, streaming.start_silver)
    arrive(spark, event("c"), event("d"), "not json")
    run(spark, streaming.start_silver)

    crash_before_commit("silver")
    crash_before_commit("quarantine")
    arrive(spark, event("e"), event("c"))              # new data, plus a duplicate from before the crash
    run(spark, streaming.start_silver)

    assert ids(spark, config.SILVER) == {"a": 1, "b": 1, "c": 1, "d": 1, "e": 1}
    assert spark.read.format("delta").load(config.QUARANTINE).count() == 1


def test_late_events_are_kept_and_very_late_ones_recovered_by_backfill(spark, lakehouse):
    arrive(spark, event("on_time"))
    run(spark, streaming.start_silver)
    arrive(spark, event("late", minutes_ago=5), event("very_late", minutes_ago=45), event("on_time"))
    run(spark, streaming.start_silver)
    assert ids(spark, config.SILVER) == {"on_time": 1, "late": 1}

    result = batch.backfill(spark, None)
    assert result["recovered"] == 1
    assert ids(spark, config.SILVER) == {"on_time": 1, "late": 1, "very_late": 1}


def test_gold_counts_every_event_silver_keeps(spark, lakehouse):
    arrive(spark, event("on_time"))
    run(spark, streaming.start_silver)
    run(spark, streaming.start_gold_minute)
    assert drain.versions_behind("silver", config.BRONZE) == drain.versions_behind("gold_minute", config.SILVER) == 0
    arrive(spark, event("late", minutes_ago=5), event("later", minutes_ago=-20))
    assert drain.versions_behind("silver", config.BRONZE) == 1
    run(spark, streaming.start_silver)
    run(spark, streaming.start_gold_minute)
    assert gold_events(spark) == sum(ids(spark, config.SILVER).values()) == 3


def test_streams_continue_after_a_backfill(spark, lakehouse):
    arrive(spark, event("on_time"))
    run(spark, streaming.start_silver)
    run(spark, streaming.start_gold_minute)
    arrive(spark, event("very_late", minutes_ago=45))
    run(spark, streaming.start_silver)

    batch.backfill(spark, None)
    arrive(spark, event("after_backfill"))
    run(spark, streaming.start_silver)
    run(spark, streaming.start_gold_minute)

    assert ids(spark, config.SILVER) == {"on_time": 1, "very_late": 1, "after_backfill": 1}
    assert gold_events(spark) == 3
