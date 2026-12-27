"""Shared settings. Values can be overridden with environment variables (see docker-compose.yml)."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "commerce-events")
TOPIC_PARTITIONS = 3

# Delta Lake tables live in a Docker volume (fast Linux filesystem); small outputs go to ./output
LAKEHOUSE = Path(os.getenv("LAKEHOUSE_DIR", str(ROOT / "lakehouse")))
BRONZE = str(LAKEHOUSE / "bronze" / "events")
SILVER = str(LAKEHOUSE / "silver" / "events")
QUARANTINE = str(LAKEHOUSE / "silver" / "quarantine")
GOLD_MINUTE = str(LAKEHOUSE / "gold" / "minute_metrics")
GOLD_DAILY = str(LAKEHOUSE / "gold" / "daily_metrics")
CHECKPOINTS = LAKEHOUSE / "_checkpoints"

OUTPUT = Path(os.getenv("OUTPUT_DIR", str(ROOT / "output")))
METRICS_DIR = OUTPUT / "metrics"
MANIFEST_DIR = OUTPUT / "manifest"

CONTRACT_PATH = ROOT / "contracts" / "events_v1.json"

WATERMARK = os.getenv("WATERMARK", "10 minutes")         # how late an event may arrive
TRIGGER = os.getenv("TRIGGER", "2 seconds")              # micro-batch interval
GOLD_TRIGGER = os.getenv("GOLD_TRIGGER", "10 seconds")
