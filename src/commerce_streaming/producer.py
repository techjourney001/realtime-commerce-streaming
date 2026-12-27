"""Publish synthetic commerce events to Kafka.

    python -m commerce_streaming.producer --events 200000 --rate 2000     # 2,000 events/sec
    python -m commerce_streaming.producer --events 100000 --rate 0        # as fast as possible

Every message is recorded in output/manifest/<run_id>.jsonl with its kind
(normal, duplicate, late, too_late, malformed) so verify can check the results.
"""
from __future__ import annotations

import argparse
import json
import time
from collections import Counter
from datetime import datetime, timezone

from confluent_kafka import Producer

from commerce_streaming.admin import ensure_topic
from commerce_streaming.config import KAFKA_BOOTSTRAP, MANIFEST_DIR, TOPIC
from commerce_streaming.generator import EventGenerator


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=200_000, help="number of messages to send")
    parser.add_argument("--rate", type=int, default=2000, help="messages per second (0 = unlimited)")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    ensure_topic()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    seed = args.seed if args.seed is not None else int(time.time())
    gen = EventGenerator(seed=seed)
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "enable.idempotence": True,        # no duplicates from producer retries
        "linger.ms": 20,
        "compression.type": "lz4",
    })
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    manifest_path = MANIFEST_DIR / f"{run_id}.jsonl"
    counts, failed = Counter(), Counter()

    def on_delivery(err, msg):
        if err is not None:
            failed[str(err)] += 1

    sent, start = 0, time.perf_counter()
    with manifest_path.open("w", encoding="utf-8") as manifest:
        while sent < args.events:
            for m in gen.messages():
                if sent >= args.events:
                    break
                while True:
                    try:
                        producer.produce(TOPIC, key=m.key, value=m.value, on_delivery=on_delivery)
                        break
                    except BufferError:            # local queue full: let it drain
                        producer.poll(0.1)
                manifest.write(json.dumps({"event_id": m.event_id, "kind": m.kind}) + "\n")
                counts[m.kind] += 1
                sent += 1
                if sent % 1000 == 0:
                    producer.poll(0)
                    if args.rate:
                        ahead = sent / args.rate - (time.perf_counter() - start)
                        if ahead > 0:
                            time.sleep(ahead)
                    if sent % 50_000 == 0:
                        print(f"  sent {sent:,} ({sent / (time.perf_counter() - start):,.0f}/s)")
    producer.flush(60)
    elapsed = time.perf_counter() - start
    summary = {"run_id": run_id, "seed": seed, "messages": sent, "seconds": round(elapsed, 1),
               "rate_per_sec": round(sent / elapsed, 1), "kinds": dict(counts),
               "delivery_failures": sum(failed.values())}
    (MANIFEST_DIR / f"{run_id}_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
