"""Spark tests: the same transformations the pipelines use, run in batch mode on small data.
Run inside Docker:  docker compose run --rm app python -m pytest
"""
import json
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from commerce_streaming.contracts import validate_event  # noqa: E402
from commerce_streaming.generator import EventGenerator  # noqa: E402
from commerce_streaming.pipelines import transforms  # noqa: E402
from commerce_streaming.pipelines.tables import SILVER_COLUMNS  # noqa: E402
from commerce_streaming.spark_session import get_spark  # noqa: E402

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests", with_kafka=False)
    yield s
    s.stop()


@pytest.fixture(scope="module")
def messages():
    gen = EventGenerator(seed=11)
    return [m for _ in range(600) for m in gen.messages(NOW)]


def bronze_df(spark, messages):
    rows = [(m.value, NOW, NOW) for m in messages]
    return spark.createDataFrame(rows, "raw_value string, kafka_ts timestamp, bronze_ts timestamp")


def test_spark_and_python_contracts_agree(spark, messages):
    """The Spark rejection logic must give the same answer as the Python contract for every message."""
    parsed = transforms.parse_events(bronze_df(spark, messages)).select("raw_value", "rejection_reason").collect()
    for row in parsed:
        try:
            event = json.loads(row["raw_value"])
        except json.JSONDecodeError:
            event = None
        assert row["rejection_reason"] == validate_event(event), row["raw_value"]


def test_malformed_go_to_quarantine(spark, messages):
    parsed = transforms.parse_events(bronze_df(spark, messages))
    quarantined = transforms.to_quarantine(parsed.filter(F.col("rejection_reason").isNotNull())).count()
    assert quarantined == sum(m.kind == "malformed" for m in messages)


def test_dedup_removes_exact_duplicates(spark, messages):
    parsed = transforms.parse_events(bronze_df(spark, messages))
    valid = parsed.filter(F.col("rejection_reason").isNull()).dropDuplicates(["event_id"])
    silver = transforms.to_silver(valid, "test")
    expected = len({m.event_id for m in messages if m.kind != "malformed"})
    assert silver.count() == expected
    assert silver.columns == SILVER_COLUMNS


def test_daily_metrics_revenue_matches_orders(spark, messages):
    parsed = transforms.parse_events(bronze_df(spark, messages))
    silver = transforms.to_silver(parsed.filter(F.col("rejection_reason").isNull()).dropDuplicates(["event_id"]), "t")
    daily = transforms.daily_metrics(silver).collect()
    expected = sum(e["price"] * e["quantity"] for e in
                   {m.event_id: json.loads(m.value) for m in messages if m.kind != "malformed"}.values()
                   if e["event_type"] == "order")
    assert sum(r["revenue"] for r in daily) == pytest.approx(expected, abs=0.05 * len(daily))
    assert all(0 <= r["session_conversion_rate"] <= 1 for r in daily)


def test_minute_metrics_count_every_event(spark, messages):
    parsed = transforms.parse_events(bronze_df(spark, messages))
    silver = transforms.to_silver(parsed.filter(F.col("rejection_reason").isNull()).dropDuplicates(["event_id"]), "t")
    total = transforms.minute_metrics(silver).agg(F.sum("events")).first()[0]
    assert total == silver.count()
