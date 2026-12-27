"""Synthetic commerce event generator.

Each simulated session follows a realistic funnel: page views -> searches -> product clicks
-> add to cart -> order. On top of the normal traffic, the generator deliberately injects
the problems a real pipeline must handle, and labels each message so results can be verified:

  duplicate  the same event re-sent (same event_id)                      -> must be removed
  late       event_time 1-5 minutes in the past (within the watermark)    -> must be kept
  too_late   event_time 30-60 minutes in the past (beyond the watermark)  -> dropped by the stream,
                                                                              recovered by backfill
  malformed  broken JSON, missing fields, unknown type or negative price  -> must be quarantined
"""
from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

PRODUCTS = [(f"P{i:04d}", round(random.Random(i).uniform(4.99, 249.99), 2)) for i in range(1, 501)]
SEARCH_TERMS = ["running shoes", "wireless headphones", "coffee machine", "desk lamp", "yoga mat",
                "phone case", "backpack", "kettle", "air fryer", "office chair"]


@dataclass
class Message:
    key: str          # Kafka key (user_id), keeps each user's events in order within a partition
    value: str        # JSON payload
    event_id: str | None
    kind: str         # normal, duplicate, late, too_late, malformed


class EventGenerator:
    def __init__(self, seed: int = 42, users: int = 20_000, duplicate_rate: float = 0.02,
                 late_rate: float = 0.03, too_late_rate: float = 0.005, malformed_rate: float = 0.005):
        self.rng = random.Random(seed)
        self.users = users
        self.rates = {"duplicate": duplicate_rate, "late": late_rate,
                      "too_late": too_late_rate, "malformed": malformed_rate}

    def _id(self) -> str:
        return uuid.UUID(int=self.rng.getrandbits(128), version=4).hex

    def session_events(self, now: datetime) -> list[dict]:
        r = self.rng
        user = f"U{r.randint(1, self.users):06d}"
        session = self._id()[:16]
        t = now
        events = []

        def add(event_type: str, **extra) -> None:
            nonlocal t
            t += timedelta(milliseconds=r.randint(50, 400))
            events.append({"event_id": self._id(), "event_type": event_type, "user_id": user,
                           "session_id": session, "event_time": t.isoformat(timespec="milliseconds"), **extra})

        for _ in range(r.randint(1, 5)):
            add("page_view")
        for _ in range(r.choices([0, 1, 2], [0.4, 0.4, 0.2])[0]):
            add("search", search_query=r.choice(SEARCH_TERMS))
        clicked = [r.choice(PRODUCTS) for _ in range(r.randint(1, 3))]
        for pid, price in clicked:
            add("click", product_id=pid, price=price)
        if r.random() < 0.30:
            pid, price = r.choice(clicked)
            qty = r.choices([1, 2, 3], [0.8, 0.15, 0.05])[0]
            add("add_to_cart", product_id=pid, price=price, quantity=qty)
            if r.random() < 0.40:
                add("order", product_id=pid, price=price, quantity=qty)
        return events

    def _malformed(self, event: dict) -> str:
        kind = self.rng.choice(["broken_json", "missing_user", "unknown_type", "negative_price"])
        if kind == "broken_json":
            return json.dumps(event)[:-7]
        bad = dict(event)
        if kind == "missing_user":
            bad.pop("user_id")
        elif kind == "unknown_type":
            bad["event_type"] = "wishlist_add"
        else:
            bad.update(event_type="order", product_id="P0001", price=-10.0, quantity=1)
        return json.dumps(bad)

    def messages(self, now: datetime | None = None) -> list[Message]:
        """Messages for one session, with anomalies injected at the configured rates."""
        now = now or datetime.now(timezone.utc)
        out = []
        for event in self.session_events(now):
            roll = self.rng.random()
            r = self.rates
            if roll < r["malformed"]:
                out.append(Message(event["user_id"], self._malformed(event), None, "malformed"))
                continue
            kind = "normal"
            if roll < r["malformed"] + r["too_late"]:
                kind = "too_late"
                shift = timedelta(minutes=self.rng.uniform(30, 60))
            elif roll < r["malformed"] + r["too_late"] + r["late"]:
                kind = "late"
                shift = timedelta(minutes=self.rng.uniform(1, 5))
            else:
                shift = timedelta(0)
            if shift:
                ts = datetime.fromisoformat(event["event_time"]) - shift
                event["event_time"] = ts.isoformat(timespec="milliseconds")
            payload = json.dumps(event)
            out.append(Message(event["user_id"], payload, event["event_id"], kind))
            if self.rng.random() < r["duplicate"]:
                out.append(Message(event["user_id"], payload, event["event_id"], "duplicate"))
        return out
