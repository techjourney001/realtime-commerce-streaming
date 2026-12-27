"""Wait until the streaming pipelines have processed everything that was sent.  Run before verify:

    python -m commerce_streaming.drain                 # wait (exit code 1 if not finished after --timeout seconds)
    python -m commerce_streaming.drain --status        # print the current backlog and exit

A checkpoint only guarantees a correct result once the backlog is processed, so checking too early looks
like data loss. The backlog is read from the streaming checkpoints, without starting Spark:
  bronze                         committed Kafka offsets, compared with the end of the topic
  silver, quarantine, gold       committed Delta version, compared with the table each one reads
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from commerce_streaming import config


def committed_offset(name: str) -> dict | None:
    """The source position of the last batch that finished (None if there is no finished batch)."""
    folder = config.CHECKPOINTS / name
    done = [int(p.name) for p in (folder / "commits").glob("[0-9]*") if p.name.isdigit()]
    if not done:
        return None
    lines = (folder / "offsets" / str(max(done))).read_text(encoding="utf-8").splitlines()
    return json.loads(lines[2])                    # line 1: version, line 2: batch metadata, line 3: source offset


def last_data_version(table: str) -> int:
    """Latest Delta version that appended data (not OPTIMIZE, empty batches or a backfill's rewrite)."""
    for log in sorted((Path(table) / "_delta_log").glob("*.json"), reverse=True):
        actions = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines() if line.strip()]
        adds, removes = (any(a.get(kind, {}).get("dataChange") for a in actions) for kind in ("add", "remove"))
        if adds and not removes:
            return int(log.stem)
    return -1


def versions_behind(name: str, source_table: str) -> int:
    position = committed_offset(name)
    # An offset (version V, index i) is part-way through version V; a finished version moves on to V + 1
    processed = position["reservoirVersion"] - 1 if position else -1
    return max(0, last_data_version(source_table) - processed)


def messages_waiting(end: dict[int, int], position: dict | None) -> int:
    read = (position or {}).get(config.TOPIC, {})
    return sum(offset - read.get(str(partition), 0) for partition, offset in end.items())


def topic_end() -> dict[int, int]:
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "drain-check"})
    try:
        partitions = consumer.list_topics(config.TOPIC, timeout=30).topics[config.TOPIC].partitions
        return {p: consumer.get_watermark_offsets(TopicPartition(config.TOPIC, p), timeout=30)[1] for p in partitions}
    finally:
        consumer.close()


def backlog() -> dict[str, int]:
    end = topic_end()
    result = {"messages_in_kafka": sum(end.values()),
              "silver_batches_finished": len(list((config.CHECKPOINTS / "silver" / "commits").glob("[0-9]*"))),
              "messages_not_in_bronze": messages_waiting(end, committed_offset("bronze")),
              "bronze_versions_not_in_silver": versions_behind("silver", config.BRONZE),
              "bronze_versions_not_in_quarantine": versions_behind("quarantine", config.BRONZE)}
    if (config.CHECKPOINTS / "gold_minute").exists():
        result["silver_versions_not_in_gold"] = versions_behind("gold_minute", config.SILVER)
    return result


def finished(b: dict[str, int]) -> bool:
    return not any(value for name, value in b.items() if "_not_in_" in name)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--status", action="store_true", help="print the backlog once and exit")
    parser.add_argument("--timeout", type=int, default=600)
    args = parser.parse_args()
    deadline = time.monotonic() + args.timeout
    while True:
        b = backlog()
        print(json.dumps(b), flush=True)
        if args.status or finished(b):
            return
        if time.monotonic() > deadline:
            sys.exit("Timed out: the streams have not caught up")
        time.sleep(5)


if __name__ == "__main__":
    main()
