"""Fast tests with no Spark or Kafka needed."""
import json
from collections import Counter
from datetime import datetime, timezone

import pytest

from commerce_streaming.config import ROOT
from commerce_streaming.contracts import is_backward_compatible, load_contract, validate_event
from commerce_streaming.generator import EventGenerator
from commerce_streaming.metrics_utils import percentile, throughput_summary

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
V1 = load_contract(ROOT / "contracts" / "events_v1.json")
V2 = load_contract(ROOT / "contracts" / "events_v2.json")


def sample(n_sessions=3000, seed=1):
    gen = EventGenerator(seed=seed)
    return [m for _ in range(n_sessions) for m in gen.messages(NOW)]


# ---------------- generator ----------------

def test_generator_is_reproducible():
    a = [m.value for m in EventGenerator(seed=7).messages(NOW)]
    b = [m.value for m in EventGenerator(seed=7).messages(NOW)]
    assert a == b


def test_all_five_event_types_appear():
    types = {json.loads(m.value)["event_type"] for m in sample() if m.kind == "normal"}
    assert types == {"page_view", "search", "click", "add_to_cart", "order"}


def test_anomaly_rates_close_to_configured():
    kinds = Counter(m.kind for m in sample())
    total = sum(kinds.values())
    assert 0.010 < kinds["duplicate"] / total < 0.030
    assert 0.015 < kinds["late"] / total < 0.045
    assert 0.001 < kinds["too_late"] / total < 0.012
    assert 0.001 < kinds["malformed"] / total < 0.012


def test_duplicates_repeat_an_existing_event():
    msgs = sample(500)
    originals = {m.event_id for m in msgs if m.kind != "duplicate"}
    assert all(m.event_id in originals for m in msgs if m.kind == "duplicate")


def test_funnel_order_within_session():
    session = EventGenerator(seed=3).session_events(NOW)
    times = [e["event_time"] for e in session]
    assert times == sorted(times)
    assert session[0]["event_type"] == "page_view"


# ---------------- data contract ----------------

def test_valid_events_pass_contract():
    for m in sample(500):
        if m.kind in ("normal", "late", "too_late", "duplicate"):
            assert validate_event(json.loads(m.value), V1) is None


def test_malformed_events_fail_contract():
    for m in sample(3000):
        if m.kind == "malformed":
            try:
                event = json.loads(m.value)
            except json.JSONDecodeError:
                event = None
            assert validate_event(event, V1) is not None


@pytest.mark.parametrize("change,reason", [
    ({"user_id": None}, "missing_user_id"),
    ({"event_type": "wishlist_add"}, "unknown_event_type"),
    ({"event_time": "yesterday"}, "invalid_event_time"),
    ({"event_type": "order", "price": -1.0, "quantity": 1}, "invalid_price_or_quantity"),
    ({"event_type": "add_to_cart", "price": 10.0, "quantity": 0}, "invalid_price_or_quantity"),
])
def test_rejection_reasons(change, reason):
    event = {"event_id": "e1", "event_type": "click", "user_id": "U1", "session_id": "s1",
             "event_time": "2026-12-09T12:00:00.000+00:00", **change}
    assert validate_event(event, V1) == reason


# ---------------- schema evolution ----------------

def test_v2_is_backward_compatible():
    ok, problems = is_backward_compatible(V1, V2)
    assert ok, problems


def test_breaking_changes_are_detected():
    broken = json.loads(json.dumps(V1))
    del broken["fields"]["session_id"]
    broken["fields"]["price"]["type"] = "string"
    broken["fields"]["device"] = {"type": "string", "required": True}
    ok, problems = is_backward_compatible(V1, broken)
    assert not ok and len(problems) == 3


# ---------------- metrics ----------------

def test_percentile_matches_known_values():
    values = list(range(1, 101))
    assert percentile(values, 50) == pytest.approx(50.5)
    assert percentile(values, 95) == pytest.approx(95.05)
    assert percentile([], 95) is None


def test_throughput_ignores_idle_batches():
    progress = [
        {"name": "silver", "numInputRows": 0, "processedRowsPerSecond": 0.0, "batchDurationMs": 100},
        {"name": "silver", "numInputRows": 1000, "processedRowsPerSecond": 5000.0, "batchDurationMs": 200},
        {"name": "silver", "numInputRows": 3000, "processedRowsPerSecond": 7000.0, "batchDurationMs": 400},
        {"name": "bronze", "numInputRows": 9999, "processedRowsPerSecond": 1.0, "batchDurationMs": 1},
    ]
    s = throughput_summary(progress, "silver")
    assert s["batches_with_data"] == 2 and s["rows_processed"] == 4000 and s["median_rows_per_sec"] == 6000.0
