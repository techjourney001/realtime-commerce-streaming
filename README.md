# Real-Time Commerce Data Platform

> **Personal project.** An event-driven streaming platform that ingests synthetic e-commerce activity through Kafka and processes it with Spark Structured Streaming into a Bronze/Silver/Gold Delta Lake, with data contracts, deduplication, late-data handling, exactly-once recovery and measured latency. Runs entirely in Docker.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Kafka-231F20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![CI](../../actions/workflows/ci.yml/badge.svg)

## Architecture

```mermaid
flowchart LR
    P[Event producer<br/>5 event types<br/>+ injected anomalies] --> K[(Kafka<br/>commerce-events<br/>3 partitions)]
    K --> B[Bronze<br/>raw messages<br/>+ Kafka metadata]
    B --> V{Data contract}
    V -->|invalid| Q[Quarantine<br/>with reason]
    V -->|valid| S[Silver<br/>parsed, deduplicated<br/>watermark 10 min]
    S --> G1[Gold<br/>per-minute metrics]
    B -.batch backfill.-> S
    S -.batch.-> G2[Gold<br/>daily metrics]
```

All tables are Delta Lake. Streaming pipelines run continuously in one Spark application; batch pipelines run on demand.

## Pipelines

| # | Pipeline | Type | What it does |
|---|---|---|---|
| 1 | `producer` | Ingestion | Publishes browsing, search, click, cart and order events to Kafka, with duplicates, late, very late and malformed messages injected and labelled |
| 2 | `bronze` | Streaming | Kafka → Bronze: raw messages exactly as received, with offsets and timestamps |
| 3 | `silver` | Streaming | Bronze → Silver: parse JSON, validate against the data contract, quarantine bad records, deduplicate by `event_id` within a 10-minute watermark |
| 4 | `gold_minute` | Streaming | Silver → Gold: events, users and revenue per event type per 1-minute window |
| 5 | `backfill` | Batch | Rebuilds Silver from Bronze for any date range, recovering events the stream dropped as too late |
| 6 | `gold_daily` | Batch | Daily business metrics: active users, sessions, conversion rate, orders, revenue, average order value |

## Reliability and Data Quality

- **Exactly-once processing.** Kafka offsets and Delta versions are tracked in checkpoints. The Silver writer uses Delta idempotent writes (`txnAppId` + `txnVersion`), so a batch replayed after a crash is skipped.
- **Data contract.** One JSON file ([contracts/events_v1.json](contracts/events_v1.json)) defines required fields, allowed values and business rules. The same contract drives the Spark validation and a pure-Python validator, and a test checks they always agree.
- **Schema evolution checks.** CI blocks contract changes that would break consumers (removed fields, changed types, new required fields).
- **Quarantine instead of failure.** Bad records are stored with a reason (`invalid_json`, `missing_user_id`, `unknown_event_type`, `invalid_price_or_quantity`…) and never stop the stream.
- **Late data.** Events up to 10 minutes late are kept; later ones are dropped by the stream and recovered by the backfill job.
- **End-to-end verification.** The producer records every message it sends; `src.verify` checks that Bronze received each one exactly once, Silver lost nothing and has no duplicates, and every malformed message was quarantined.
- **Monitoring.** Streaming progress (rows, rows/sec, batch duration) is logged every 5 seconds; the Spark UI is on port 4040.

## Results

<!-- TODO: fill in from output/metrics/summary.json, verify.json and optimize.json, then delete this comment -->

| Metric | Result |
|---|---|
| Events processed | TBD |
| P50 / P95 / P99 latency (Kafka → Silver) | TBD |
| Silver throughput (median / peak rows per second) | TBD |
| Duplicates removed | TBD |
| Malformed records quarantined | TBD |
| Recovery scenarios passed | TBD / 5 |
| Silver files before → after compaction | TBD |
| User lookup query time before → after | TBD |

**Test environment:** <!-- TODO: e.g. Windows laptop, Docker Desktop with N CPUs and N GB memory, Spark local mode -->

Recovery scenarios and how they're verified: [docs/recovery_scenarios.md](docs/recovery_scenarios.md).

## Project Structure

```
.
├── docker-compose.yml      # Kafka + streaming app + one-off tools
├── Dockerfile              # Python 3.11, Java 17, PySpark 3.5, Delta 3.2
├── contracts/              # Data contracts (v1, and a compatible v2)
├── src/
│   ├── producer.py         # Pipeline 1: synthetic events to Kafka
│   ├── generator.py        # Session simulation and anomaly injection
│   ├── pipelines/
│   │   ├── streaming.py    # Pipelines 2-4: bronze, silver, gold_minute
│   │   ├── transforms.py   # Shared transformations (stream and batch)
│   │   └── tables.py       # Delta table schemas
│   ├── batch.py            # Pipelines 5-6: backfill, gold_daily
│   ├── run_streaming.py    # Starts streaming pipelines and monitoring
│   ├── contracts.py        # Contract validation and compatibility rules
│   ├── measure.py          # Latency, throughput and volumes
│   ├── verify.py           # End-to-end correctness checks
│   ├── optimize.py         # Delta compaction and benchmark
│   └── reset.py            # Clean slate
├── tests/
│   ├── unit/               # 16 fast tests (no Spark needed)
│   └── spark/              # 5 Spark transformation tests
├── docs/recovery_scenarios.md
└── .github/workflows/ci.yml
```

## How to Run

Requires Docker Desktop (4 GB+ memory for Docker).

```bash
docker compose build                                     # first time: 5-10 minutes
docker compose up -d kafka streaming                     # start Kafka and the streaming pipelines
docker compose run --rm app python -m src.producer --events 200000 --rate 2000
docker compose run --rm app python -m src.measure        # latency, throughput, volumes
docker compose run --rm app python -m src.verify         # correctness checks
docker compose stop streaming
docker compose run --rm app python -m src.batch gold_daily
docker compose run --rm app python -m src.optimize
docker compose run --rm app python -m pytest             # all tests
```

Spark UI: http://localhost:4040 while the streaming pipelines run.

## Limitations

- **Single machine.** Spark runs in local mode and Kafka has one broker, so absolute throughput reflects a laptop, not a cluster.
- **Synthetic data.** Traffic patterns and anomalies are simulated.
- **Local lakehouse.** Delta tables are stored in a Docker volume; there is no catalog, access control or orchestration service. On Databricks, Unity Catalog and Workflows would provide these, and the pipeline code would run largely unchanged.

## What I Learned

<!-- TODO: 2–4 honest points in your own words -->
