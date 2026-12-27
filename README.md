# Real-Time Commerce Data Platform

**A streaming platform that survives crashes without losing or repeating an event, and proves it on every pull request.**
Kafka and Spark Structured Streaming turn shop activity into Bronze, Silver and Gold Delta tables. All data is simulated.

[![CI](https://github.com/techjourney001/realtime-commerce-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/techjourney001/realtime-commerce-streaming/actions/workflows/ci.yml) [![Recovery tests](https://github.com/techjourney001/realtime-commerce-streaming/actions/workflows/recovery.yml/badge.svg)](https://github.com/techjourney001/realtime-commerce-streaming/actions/workflows/recovery.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?style=for-the-badge)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-0A9EDC?style=for-the-badge&logo=pytest&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)

> Inspired by my professional experience building batch and real-time data pipelines at a large e-commerce company.
> This is an independent project: it contains no company code, data or internal designs, and **all events are generated** by `generator.py`.

## Highlights

| | |
|---|---|
| **Exactly once, proven** | CI kills the Spark or the broker container while events are flowing. All 100,000 events arrive once: none lost, none repeated. |
| **Data contract** | One JSON contract drives the Spark validation and a Python validator. CI rejects a new version that would break consumers. |
| **Bad data does not stop the stream** | Invalid events go to a quarantine table with the reason. |
| **Late data handled** | Up to 10 minutes late is merged into the right minute. Anything later is recovered by a backfill. |
| **Measured, then tuned** | P95 latency reduced by 42% (54.5 s to 31.5 s) at 2,000 events per second on one laptop. |
| **Portable by design** | The same pipelines pass the crash test on Kafka and on Redpanda. Broker, compute and storage can each be [switched](#swap-a-platform). |
| **Ready to operate** | A [runbook](docs/runbook.md) for crashes, backfills, lost data and contract changes. |

---

## The business problem

A shop wants to see orders, revenue and conversion within a minute, and trust the numbers. Real event streams make that hard:

1. **Events arrive twice**, because producers retry.
2. **Events arrive late**, for example from phones that were offline.
3. **Events are broken**, when an app release changes a field.
4. **Machines crash**, in the middle of a batch.

Each of these can silently change a revenue figure. This platform handles all four, and checks the result against a record of every message sent.

---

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

All tables are Delta Lake. The streaming pipelines run continuously, and the batch pipelines run on demand.

| # | Pipeline | Type | What it does |
|---|---|---|---|
| 1 | `producer` | Ingestion | Publishes browsing, search, click, cart and order events to Kafka, with duplicates, late, very late and malformed messages injected and labelled |
| 2 | `bronze` | Streaming | Kafka → Bronze: raw messages exactly as received, with offsets and timestamps |
| 3 | `silver` | Streaming | Bronze → Silver: parse JSON, validate against the data contract, quarantine bad records, deduplicate by `event_id` within a 10-minute watermark |
| 4 | `gold_minute` | Streaming | Silver → Gold: events, users and revenue per event type per 1-minute window. Late events update the window they belong to (Delta `MERGE`) |
| 5 | `backfill` | Batch | Rebuilds Silver from Bronze for one day or all days, recovering events the stream dropped as too late, then rebuilds per-minute Gold |
| 6 | `gold_daily` | Batch | Daily business metrics: active users, sessions, conversion rate, orders, revenue, average order value |

---

## Reliability and data quality

- **Exactly-once processing.** Kafka offsets and Delta versions are tracked in checkpoints. The Silver writer uses Delta idempotent writes (`txnAppId` + `txnVersion`), so a batch replayed after a crash is skipped. If Kafka no longer has a message the stream still needs, the stream stops instead of skipping it.
- **Data contract.** One JSON file ([contracts/events_v1.json](contracts/events_v1.json)) defines required fields, allowed values and business rules. The same contract drives the Spark validation and a pure-Python validator, and a test checks they always agree.
- **Schema evolution checks.** CI blocks contract changes that would break consumers (removed fields, changed types, new required fields).
- **Quarantine instead of failure.** Bad records are stored with a reason (`invalid_json`, `missing_user_id`, `unknown_event_type`, `invalid_price_or_quantity`…) and never stop the stream.
- **Late data.** Events up to 10 minutes late are kept; later ones are dropped by the stream and recovered by the backfill job.
- **End-to-end verification.** The producer records every message it sends; `verify` checks that Bronze received each one exactly once, Silver lost nothing and has no duplicates, every malformed message was quarantined, and Gold counts every Silver event. `drain` first waits until the streams have caught up.
- **Monitoring.** Streaming progress (rows, rows/sec, batch duration) is logged every 5 seconds; the Spark UI is on port 4040.

---

## Results

Measured on a Windows laptop: Docker Desktop with 8 CPUs and 5 GB memory, Spark in local mode, single Kafka broker. Each run sends 200,000 events at 2,000 events per second.

### Correctness (`verify`, all checks passed on both runs)

| Check | Result |
|---|---|
| Messages sent → Bronze | 200,000 → 200,000 (exactly once) |
| Duplicates injected → removed | 3,837 → all removed (0 duplicate rows in Silver) |
| Valid events lost | 0 |
| Malformed sent → quarantined | 972 → 972 (4 reasons: invalid JSON, missing user, unknown type, invalid price) |
| Events older than the 10-minute watermark | 849 dropped by the stream, by design (recovered by the backfill job) |

### Latency and throughput

| Metric | Baseline | Tuned |
|---|---|---|
| P50 latency (Kafka → Silver) | 29.7 s | **20.5 s** |
| P95 latency | 54.5 s | **31.5 s** (−42%) |
| P99 latency | 58.5 s | **33.5 s** |
| Silver throughput, median / peak | 1,733 / 2,715 rows/s | **2,269 / 3,242 rows/s** |
| Median Silver batch duration | 14.5 s | **9.2 s** |

**What the tuning changed:** the baseline ran with Docker's default 3.9 GB of memory, which Kafka (about 1 GB by default) and Spark were competing for, so every micro-batch took 12+ seconds even when nearly empty. The tuned run raised Docker's memory to 5 GB, capped Kafka's heap at 512 MB, and ran only the Bronze and Silver streams during the latency test.

**Why latency is still high:** every event passes through two micro-batches (Kafka → Bronze → Silver), and each batch still carries about 8–9 seconds of fixed overhead on a laptop (parsing, deduplication state, Delta commits). Lower latency would need more cores and memory, or merging the Bronze and Silver stages.

### Recovery

| Scenario | Status |
|---|---|
| Duplicate events | ✅ Verified: 0 duplicates in Silver |
| Malformed events | ✅ Verified: all quarantined, stream kept running |
| Late and very late events | ✅ Verified: late kept, very late dropped by watermark as designed |
| Streaming app crash | ✅ Verified: Spark container killed and replaced with 9,000 messages not yet read; all 100,000 arrived once |
| Kafka broker crash | ✅ Verified: broker container killed and replaced with 5,000 messages not yet read; all 100,000 arrived once |
| Redpanda instead of Kafka, broker crash | ✅ Verified: broker container killed and replaced with 3,000 messages not yet read; all 100,000 arrived once |
| Backfill after a crash | ✅ Verified: all very late events recovered, still no duplicates, and Gold matches Silver |

The crash tests kill a real container with `SIGKILL` while events are being sent, and run in GitHub Actions on every pull request.

How each scenario is triggered and verified: [docs/recovery_scenarios.md](docs/recovery_scenarios.md).

---

## Testing and CI

| Workflow | Checks |
|---|---|
| **CI** ([`ci.yml`](.github/workflows/ci.yml)) | `ruff check` · contract compatibility · 30 tests: 21 unit tests and 9 on Spark, covering crash replay, late data and streams after a backfill |
| **Recovery tests** ([`recovery.yml`](.github/workflows/recovery.yml)) | Starts the whole platform in Docker, sends 100,000 events, kills Spark, Kafka or Redpanda, waits for the streams to catch up, verifies every event, then runs the backfill and verifies again |

---

## Run it

Needs Docker Desktop with at least 4 GB of memory. The first build takes 5 to 10 minutes.

```bash
docker compose build
docker compose up -d kafka streaming                                # Kafka, Bronze and Silver
docker compose run --rm app python -m commerce_streaming.producer --events 200000 --rate 2000
docker compose run --rm app python -m commerce_streaming.drain      # wait until the streams have caught up
docker compose run --rm app python -m commerce_streaming.verify     # check every event
docker compose run --rm app python -m commerce_streaming.measure    # latency, throughput and volumes
```

The Spark UI is at http://localhost:4040. To add the per-minute Gold stream, set `PIPELINES=bronze,silver,gold_minute` before `docker compose up` (it needs more memory).

<details>
<summary>Batch jobs, tests and crash scenarios</summary>

```bash
docker compose stop streaming
docker compose run --rm app python -m commerce_streaming.batch backfill      # recover very late events
docker compose run --rm app python -m commerce_streaming.batch gold_daily    # daily metrics
docker compose run --rm app python -m commerce_streaming.optimize            # compact small files
docker compose run --rm app python -m pytest                                 # unit and Spark tests

# Crash tests use their own volumes, so your tables are not touched. Stop the services above first.
python tests/recovery/run_scenario.py streaming                              # or: kafka, redpanda
```

</details>

---

## Engineering standards

An independent project, built to the standards of a production system. Each one can be checked in this repository.

| Standard | How it is applied | Evidence |
|---|---|---|
| **Code quality** | Linting on every pull request, a standard Python package, unit and Spark tests | [`ci.yml`](.github/workflows/ci.yml), [`pyproject.toml`](pyproject.toml) |
| **Change control** | `main` is protected: a change needs a pull request and green checks, including both crash tests | [`CONTRIBUTING.md`](CONTRIBUTING.md) |
| **Security** | No credentials in the code, secret scanning, read-only CI permissions | [`SECURITY.md`](SECURITY.md) |
| **Data contracts** | Versioned event contracts, with an automatic compatibility check | [`contracts/`](contracts), [`check_schema.py`](src/commerce_streaming/check_schema.py) |
| **Reliability** | Recovery is tested by killing real containers, not assumed | [`recovery.yml`](.github/workflows/recovery.yml), [reports](results/recovery) |
| **Configuration** | Settings come from environment variables | [`config.py`](src/commerce_streaming/config.py) |
| **Operations** | Health signals, backfill and crash procedures | [`runbook.md`](docs/runbook.md) |

<details>
<summary>References</summary>

- Spark: [Structured Streaming guide](https://archive.apache.org/dist/spark/docs/3.5.8/structured-streaming-programming-guide.html) (watermarks, checkpoints, `foreachBatch`)
- Delta Lake: [streaming reads and writes](https://docs.delta.io/delta-streaming/) (idempotent writes, `skipChangeCommits`)
- Databricks: [medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/latest/), as background: the contracts here use a smaller format of their own
- [Google SRE Book](https://sre.google/sre-book/table-of-contents/) and [The Twelve-Factor App: config](https://12factor.net/config)
- GitHub: [secure use of Actions](https://docs.github.com/en/actions/reference/security/secure-use)

</details>

---

## Swap a platform

Platform details are kept in a few places, so one layer can change without rewriting the pipelines:

- `config.py` holds every address and path, and reads the main ones from environment variables
- `get_spark()` is the only place that creates a Spark session
- the transformations take DataFrames and return DataFrames, so they do not know where the data comes from

```mermaid
flowchart LR
    SRC["<b>Event source</b><br/>Event generator<br/>⇄ any application"]:::design --> BR
    BR["<b>Message broker</b><br/>Apache Kafka<br/>⇄ Redpanda · Amazon MSK<br/>Azure Event Hubs"]:::verified --> CORE
    DE["<b>Deployment</b><br/>Docker Compose<br/>⇄ Kubernetes"]:::design --> CORE
    CORE["<b>Pipelines and<br/>data contract</b><br/>validate, deduplicate,<br/>aggregate, recover<br/><i>stay the same</i>"]:::core
    CORE --> CO["<b>Compute</b><br/>Spark in Docker<br/>⇄ Databricks<br/>EMR · Dataproc"]:::design
    CORE --> LO["<b>Table location</b><br/>Docker volume<br/>⇄ any mounted disk"]:::verified
    CORE --> OS["<b>Object storage</b><br/>Docker volume<br/>⇄ S3 · Azure Data Lake<br/>Google Cloud Storage"]:::design
    classDef core fill:#1f4e79,stroke:#1f4e79,color:#ffffff
    classDef verified fill:#d9f2e3,stroke:#1a7f37,stroke-width:2px,color:#10331c
    classDef design fill:#f3f4f6,stroke:#6b7280,stroke-dasharray:5 4,color:#1f2937
```

Blue: stays the same. Green: verified, at least one of the options has been run. Grey, dashed: by design, not run yet.

| Layer | Used here | Can switch to | How to switch | Status |
|---|---|---|---|---|
| Table location | Docker volume | Any local or mounted disk | Set `LAKEHOUSE_DIR` | **Verified**: every Docker run sets it |
| Message broker | Apache Kafka | [Redpanda](https://docs.redpanda.com/streaming/current/develop/kafka-clients/) | Add [`docker-compose.redpanda.yml`](docker-compose.redpanda.yml) to the command. No code change | **Verified** in CI, with a broker crash |
| Message broker | Apache Kafka | Amazon MSK, Confluent Cloud, [Azure Event Hubs](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview) | Set `KAFKA_BOOTSTRAP` and `KAFKA_TOPIC`, and add sign-in options where the code connects: `producer.py`, `admin.py`, `drain.py` and the Bronze stream. Check the producer's `lz4` compression, which not every service accepts | *By design* |
| Event source | Event generator | Any application | Send JSON that follows the [data contract](contracts/events_v1.json) to the topic. The pipelines stay the same | *By design* |
| Compute | Spark in Docker | Databricks, Amazon EMR, Google Dataproc | Change `get_spark()` in `spark_session.py`: the platform provides the cluster and the libraries | *By design* |
| Object storage | Docker volume | Amazon S3, Azure Data Lake Storage, Google Cloud Storage | Use storage URLs in `config.py`, add the storage connector, and replace the local file checks in `drain.py`, `verify.py` and `reset.py` | *By design* |
| Deployment | Docker Compose | Kubernetes | Use the same image and environment variables. Write the manifests and volumes | *By design* |
| Table format | Delta Lake | Apache Iceberg | The largest change: the idempotent write, the `MERGE` and the backlog check use Delta features | *By design* |

**Verified** means it has been run. *By design* means the switching point exists, but that platform has not been run yet.

For example, this runs the whole platform on Redpanda:

```bash
docker compose -f docker-compose.yml -f docker-compose.redpanda.yml up -d kafka streaming
```

---

## Design choices and limits

| Choice | Why |
|---|---|
| Bronze keeps every message unchanged | Silver and Gold can always be rebuilt, also after a mistake in the code |
| Bronze and Silver are separate streams | A problem in the parsing never blocks the ingestion. The price is one more micro-batch of latency |
| Same 10-minute watermark in Silver and Gold | With a shorter one, Gold would miss late events that Silver has kept |
| Gold is merged, not appended | A minute is visible at once and corrected when late events arrive |
| The stream stops if Kafka has lost messages | A visible failure is better than a silent gap in revenue |
| One laptop, one broker, Spark in local mode | It shows correctness and recovery, not throughput at scale. Production would need at least three brokers and a Spark cluster |
| No catalog, access control or scheduler | Out of scope here. The [CDD project](https://github.com/techjourney001/cdd-remediation-lakehouse) shows these on Databricks |

---

## Project structure

```
realtime-commerce-streaming/
├── contracts/                  # Event contracts: v1 and a compatible v2
├── src/commerce_streaming/
│   ├── generator.py, producer.py    # simulated events → Kafka
│   ├── pipelines/                   # bronze, silver, gold_minute; shared transformations; table schemas
│   ├── run_streaming.py             # starts the streams and records their progress
│   ├── batch.py                     # backfill, gold_daily
│   ├── contracts.py, check_schema.py  # validation and compatibility rules
│   ├── drain.py, verify.py          # wait for the streams, then check every event
│   └── measure.py, optimize.py      # latency and throughput; file compaction
├── tests/                      # unit, spark, and recovery (kills real containers)
├── results/                    # Measured latency runs and crash reports
├── docs/                       # Runbook and recovery scenarios
├── .github/workflows/          # CI and recovery tests
├── docker-compose.redpanda.yml  # Runs the platform on Redpanda instead of Kafka
└── docker-compose.yml, Dockerfile
```
