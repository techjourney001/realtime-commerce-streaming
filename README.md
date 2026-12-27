# Real-Time Commerce Data Platform

> **Personal project.** An event-driven streaming platform that ingests synthetic e-commerce activity through Kafka and processes it with Spark Structured Streaming into a Bronze/Silver/Gold Delta Lake, with data contracts, deduplication, late-data handling, exactly-once recovery and measured latency. Runs entirely in Docker.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Kafka-231F20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![CI](../../actions/workflows/ci.yml/badge.svg)
![Recovery tests](../../actions/workflows/recovery.yml/badge.svg)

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
| 4 | `gold_minute` | Streaming | Silver → Gold: events, users and revenue per event type per 1-minute window. Late events update the window they belong to (Delta `MERGE`) |
| 5 | `backfill` | Batch | Rebuilds Silver from Bronze for one day or all days, recovering events the stream dropped as too late, then rebuilds per-minute Gold |
| 6 | `gold_daily` | Batch | Daily business metrics: active users, sessions, conversion rate, orders, revenue, average order value |

## Reliability and Data Quality

- **Exactly-once processing.** Kafka offsets and Delta versions are tracked in checkpoints. The Silver writer uses Delta idempotent writes (`txnAppId` + `txnVersion`), so a batch replayed after a crash is skipped. If Kafka no longer has a message the stream still needs, the stream stops instead of skipping it.
- **Data contract.** One JSON file ([contracts/events_v1.json](contracts/events_v1.json)) defines required fields, allowed values and business rules. The same contract drives the Spark validation and a pure-Python validator, and a test checks they always agree.
- **Schema evolution checks.** CI blocks contract changes that would break consumers (removed fields, changed types, new required fields).
- **Quarantine instead of failure.** Bad records are stored with a reason (`invalid_json`, `missing_user_id`, `unknown_event_type`, `invalid_price_or_quantity`…) and never stop the stream.
- **Late data.** Events up to 10 minutes late are kept; later ones are dropped by the stream and recovered by the backfill job.
- **End-to-end verification.** The producer records every message it sends; `src.verify` checks that Bronze received each one exactly once, Silver lost nothing and has no duplicates, every malformed message was quarantined, and Gold counts every Silver event. `src.drain` first waits until the streams have caught up.
- **Monitoring.** Streaming progress (rows, rows/sec, batch duration) is logged every 5 seconds; the Spark UI is on port 4040.

## Results

Measured on a Windows laptop: Docker Desktop with 8 CPUs and 5 GB memory, Spark in local mode, single Kafka broker. Each run sends 200,000 events at 2,000 events per second.

### Correctness (`src.verify`, all checks passed on both runs)

| Check | Result |
|---|---|
| Messages sent → Bronze | 200,000 → 200,000 (exactly once) |
| Duplicates injected → removed | 3,837 → all removed (0 duplicate rows in Silver) |
| Valid events lost | 0 |
| Malformed sent → quarantined | 972 → 972 (4 reasons: invalid JSON, missing user, unknown type, invalid price) |
| Events older than the 10-minute watermark | 849 dropped by the stream, by design (recovered by the backfill job) |

### Latency and Throughput

| Metric | Baseline | Tuned |
|---|---|---|
| P50 latency (Kafka → Silver) | 29.7 s | **20.5 s** |
| P95 latency | 54.5 s | **31.5 s** (−42%) |
| P99 latency | 58.5 s | **33.5 s** |
| Silver throughput, median / peak | 1,733 / 2,715 rows/s | **2,269 / 3,242 rows/s** |
| Median Silver batch duration | 14.5 s | **9.2 s** |

**What the tuning changed:** the baseline ran with Docker's default 3.9 GB of memory, which Kafka (about 1 GB by default) and Spark were competing for, so every micro-batch took 12+ seconds even when nearly empty. The tuned run raised Docker's memory to 5 GB, capped Kafka's heap at 512 MB, and ran only the Bronze and Silver streams during the latency test.

**Why latency is still high:** every event passes through two micro-batches (Kafka → Bronze → Silver), and each batch still carries about 8–9 seconds of fixed overhead on a laptop (parsing, deduplication state, Delta commits). Lower latency would need more cores and memory, or merging the Bronze and Silver stages.

### Recovery Scenarios

| Scenario | Status |
|---|---|
| Duplicate events | ✅ Verified: 0 duplicates in Silver |
| Malformed events | ✅ Verified: all quarantined, stream kept running |
| Late and very late events | ✅ Verified: late kept, very late dropped by watermark as designed |
| Streaming app crash | ✅ Verified: Spark container killed and replaced with 9,000 messages not yet read; all 100,000 arrived once |
| Kafka broker crash | ✅ Verified: broker container killed and replaced with 5,000 messages not yet read; all 100,000 arrived once |
| Backfill after a crash | ✅ Verified: all very late events recovered, still no duplicates, and Gold matches Silver |

The crash tests kill a real container with `SIGKILL` while events are being sent, and run in GitHub Actions on every pull request.

How each scenario is triggered and verified: [docs/recovery_scenarios.md](docs/recovery_scenarios.md).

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
│   ├── drain.py            # Waits until the streams have caught up
│   ├── verify.py           # End-to-end correctness checks
│   ├── optimize.py         # Delta compaction and benchmark
│   └── reset.py            # Clean slate
├── tests/
│   ├── unit/               # 21 fast tests (no Spark needed)
│   ├── spark/              # 9 Spark tests: transformations, crash replay, late data, backfill
│   └── recovery/           # Kills the Spark or Kafka container mid-run and verifies every event
├── docs/recovery_scenarios.md
└── .github/workflows/       # ci.yml (lint, contracts, tests) and recovery.yml (container crashes)
```

## How to Run

Requires Docker Desktop (4 GB+ memory for Docker).

```bash
docker compose build                                     # first time: 5-10 minutes
docker compose up -d kafka streaming                     # start Kafka and the Bronze + Silver streams
docker compose run --rm app python -m src.run_streaming --pipelines gold_minute   # Gold per-minute stream (separately, to save memory)
docker compose run --rm app python -m src.producer --events 200000 --rate 2000
docker compose run --rm app python -m src.drain          # wait until the streams have caught up
docker compose run --rm app python -m src.measure        # latency, throughput, volumes
docker compose run --rm app python -m src.verify         # correctness checks
docker compose stop streaming
docker compose run --rm app python -m src.batch gold_daily
docker compose run --rm app python -m src.optimize
docker compose run --rm app python -m pytest             # unit and Spark tests
```

To repeat a crash test (own volumes, so your tables are not touched; stop the services above first):

```bash
python tests/recovery/run_scenario.py streaming          # or: kafka
```

Spark UI: http://localhost:4040 while the streaming pipelines run.

## Limitations

- **Single machine.** Spark runs in local mode and Kafka has one broker, so absolute throughput reflects a laptop, not a cluster.
- **Synthetic data.** Traffic patterns and anomalies are simulated.
- **Local lakehouse.** Delta tables are stored in a Docker volume; there is no catalog, access control or orchestration service. On Databricks, Unity Catalog and Workflows would provide these, and the pipeline code would run largely unchanged.

## What I Learned

- **Memory, not code, was the first bottleneck.** With Docker's default memory, Kafka and two Spark applications competed for 3.9 GB, and every batch took 12+ seconds even when empty. Giving Docker more memory and capping Kafka's heap cut P95 latency by 42% without changing any pipeline code.
- **Verification has to wait for the stream to drain.** My first check after a crash test showed "missing" events. Bronze had every message; Silver simply hadn't finished catching up when I stopped it. Checkpoints only guarantee correctness once the backlog is processed, so `src.drain` now reads the checkpoints and waits.
- **A backfill can break the streams downstream.** Rewriting Silver stopped the Gold stream from restarting, because Delta streams expect a table that only grows. Gold now skips the rewrite and the backfill rebuilds Gold itself. A test that restarts the streams after a backfill found it.
- **Watermarks have to match along the pipeline.** Silver waited 10 minutes for late events but Gold only 2, so Gold missed events that Silver had kept. Both now use the same watermark, and verification compares the two tables.
- **End-to-end checks beat row counts.** Recording every message the producer sends made it possible to prove exactly-once delivery, zero duplicates and complete quarantine, instead of just reporting totals.
- **Streaming creates small files.** Reading the Silver table was slow because every 2-second batch writes new files, which is why Delta compaction is part of the design.
