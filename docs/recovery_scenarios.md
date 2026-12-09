# Recovery Scenarios

Each scenario is run while the producer is sending events, then checked with `python -m src.verify`, which compares what reached the lakehouse with the producer's manifest of every message sent.

| # | Scenario | How it's triggered | What should happen | Verified by |
|---|---|---|---|---|
| 1 | **Streaming app crash** | `docker compose stop streaming` mid-run, then `docker compose start streaming` | Resumes from checkpoints; no events lost or duplicated | `bronze_exactly_once`, `silver_no_data_loss`, `silver_no_duplicates` |
| 2 | **Kafka broker restart** | `docker compose restart kafka` mid-run | Producer retries (idempotent, so no duplicates); stream reconnects and catches up | Same checks |
| 3 | **Duplicate events** | ~2% of events re-sent by the producer | Removed in Silver by `dropDuplicatesWithinWatermark(event_id)` | `silver_no_duplicates`; `duplicates_removed` count |
| 4 | **Malformed events** | ~0.5% broken JSON, missing fields, unknown types, negative prices | Sent to the quarantine table with a reason; the pipeline keeps running | `malformed_quarantined`; quarantine reasons |
| 5 | **Late and very late events** | ~3% arrive 1–5 min late; ~0.5% arrive 30–60 min late | Late events kept (within the 10-minute watermark); very late events dropped by the stream, then recovered by the batch backfill from Bronze | `silver_no_data_loss`; `too_late_dropped` before and after backfill |

## Why It Works

- **Kafka → Bronze:** Spark tracks Kafka offsets in the checkpoint and commits them together with the Delta write, so each message lands exactly once.
- **Bronze → Silver:** the stream reads Delta versions tracked in its checkpoint. The Silver writer uses Delta's idempotent writes (`txnAppId` + `txnVersion` = batch ID), so a batch replayed after a crash is skipped instead of written twice.
- **Deduplication state** survives restarts in the RocksDB state store inside the checkpoint.
- **Bronze keeps everything**, so any downstream table can be rebuilt with the backfill job.

## Results

<!-- TODO: after running the scenarios, record each result here (PASS/FAIL and key numbers from output/metrics/verify.json) -->
