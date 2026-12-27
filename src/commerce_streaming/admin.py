"""Kafka topic administration."""
from __future__ import annotations

import time

from confluent_kafka.admin import AdminClient, NewTopic

from commerce_streaming.config import KAFKA_BOOTSTRAP, TOPIC, TOPIC_PARTITIONS


def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})


def ensure_topic(topic: str = TOPIC, partitions: int = TOPIC_PARTITIONS) -> None:
    client = admin()
    if topic in client.list_topics(timeout=10).topics:
        return
    futures = client.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    for f in futures.values():
        f.result()
    print(f"Created topic {topic} with {partitions} partitions")


def delete_topic(topic: str = TOPIC) -> None:
    client = admin()
    if topic not in client.list_topics(timeout=10).topics:
        return
    for f in client.delete_topics([topic]).values():
        f.result()
    for _ in range(30):                       # deletion is asynchronous
        if topic not in client.list_topics(timeout=10).topics:
            break
        time.sleep(1)
    print(f"Deleted topic {topic}")


if __name__ == "__main__":
    ensure_topic()
