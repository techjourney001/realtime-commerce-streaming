"""Data contract: one JSON file defines the event schema and rules.

The same contract drives three things:
  validate_event()       pure-Python check (producer manifest, unit tests)
  spark_rejection_reason()  Spark expression used by the Silver pipeline to quarantine bad records
  is_backward_compatible()  schema evolution check run in CI before a new version is accepted
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

from commerce_streaming.config import CONTRACT_PATH


def load_contract(path: Path = CONTRACT_PATH) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _parse_time(value) -> bool:
    try:
        datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def validate_event(event, contract: dict | None = None) -> str | None:
    """Return None if the event meets the contract, otherwise the rejection reason.

    The order of checks matches spark_rejection_reason() exactly.
    """
    contract = contract or load_contract()
    if not isinstance(event, dict):
        return "invalid_json"
    fields = contract["fields"]
    if all(event.get(f) is None for f in ("event_id", "event_type", "user_id")):
        return "invalid_json"
    for name, spec in fields.items():
        if spec.get("required") and event.get(name) in (None, ""):
            return f"missing_{name}"
    if event["event_type"] not in fields["event_type"]["allowed"]:
        return "unknown_event_type"
    if not _parse_time(event["event_time"]):
        return "invalid_event_time"
    for rule in contract.get("rules", []):
        if event["event_type"] in rule["applies_to"]:
            price, qty = event.get("price"), event.get("quantity")
            if price is None or qty is None or price < rule["price_min"] or qty < rule["quantity_min"]:
                return "invalid_price_or_quantity"
    return None


def is_backward_compatible(old: dict, new: dict) -> tuple[bool, list[str]]:
    """A new version is backward compatible if existing consumers keep working:
    no field removed, no type changed, no new required field, no allowed value removed."""
    problems = []
    for name, spec in old["fields"].items():
        if name not in new["fields"]:
            problems.append(f"field removed: {name}")
            continue
        n = new["fields"][name]
        if n["type"] != spec["type"]:
            problems.append(f"type changed: {name} {spec['type']} -> {n['type']}")
        removed = set(spec.get("allowed", [])) - set(n.get("allowed", spec.get("allowed", [])))
        if removed:
            problems.append(f"allowed values removed from {name}: {sorted(removed)}")
        if n.get("required") and not spec.get("required"):
            problems.append(f"field became required: {name}")
    for name, spec in new["fields"].items():
        if name not in old["fields"] and spec.get("required"):
            problems.append(f"new required field: {name}")
    return (not problems, problems)


# ---------------------------------------------------------------- Spark side

SPARK_TYPES = {"string": "StringType", "double": "DoubleType", "int": "IntegerType", "timestamp": "StringType"}


def spark_schema(contract: dict | None = None):
    """Schema used to parse the raw JSON. Timestamps are parsed as strings, then converted."""
    from pyspark.sql import types as T
    contract = contract or load_contract()
    return T.StructType([T.StructField(name, getattr(T, SPARK_TYPES[spec["type"]])(), True)
                         for name, spec in contract["fields"].items()])


def spark_rejection_reason(contract: dict | None = None):
    """Spark column: null for valid rows, otherwise the reason (same order as validate_event)."""
    from pyspark.sql import functions as F
    contract = contract or load_contract()
    fields = contract["fields"]
    reason = F.when(F.col("event_id").isNull() & F.col("event_type").isNull() & F.col("user_id").isNull(),
                    F.lit("invalid_json"))
    for name, spec in fields.items():
        if spec.get("required"):
            c = F.col(name)
            reason = reason.when(c.isNull() | (c.cast("string") == ""), F.lit(f"missing_{name}"))
    reason = reason.when(~F.col("event_type").isin(fields["event_type"]["allowed"]), F.lit("unknown_event_type"))
    reason = reason.when(F.col("event_ts").isNull(), F.lit("invalid_event_time"))
    for rule in contract.get("rules", []):
        bad = (F.col("price").isNull() | F.col("quantity").isNull()
               | (F.col("price") < rule["price_min"]) | (F.col("quantity") < rule["quantity_min"]))
        reason = reason.when(F.col("event_type").isin(rule["applies_to"]) & bad, F.lit("invalid_price_or_quantity"))
    return reason
