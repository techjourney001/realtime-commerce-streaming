# Recovery Scenarios

Scenarios 1, 2 and 6 kill a real container while events are flowing: `python tests/recovery/run_scenario.py streaming` (or `kafka`, or `redpanda`). They run in [GitHub Actions](../.github/workflows/recovery.yml) on every pull request. The script waits until the streams have caught up (`drain`), then `verify` compares what reached the lakehouse with the producer's manifest of every message sent. The same runs also contain duplicate, malformed, late and very late events, and end with a backfill.

| # | Scenario | How it's triggered | What should happen | Verified by |
|---|---|---|---|---|
| 1 | **Streaming app crash** | `SIGKILL` to the streaming container a third of the way through, removed, and replaced by a new one 10 seconds later. Only the Docker volumes survive | Resumes from checkpoints; no events lost or duplicated | `bronze_exactly_once`, `silver_no_data_loss`, `silver_no_duplicates` |
| 2 | **Kafka broker crash** | `SIGKILL` to the Kafka container a third of the way through, removed, and replaced by a new one 10 seconds later. Only the Docker volumes survive | Producer retries (idempotent, so no duplicates); stream reconnects and catches up | Same checks |
| 3 | **Duplicate events** | ~2% of events re-sent by the producer | Removed in Silver by `dropDuplicatesWithinWatermark(event_id)` | `silver_no_duplicates`; `duplicates_removed` count |
| 4 | **Malformed events** | ~0.5% broken JSON, missing fields, unknown types, negative prices | Sent to the quarantine table with a reason; the pipeline keeps running | `malformed_quarantined`; quarantine reasons |
| 5 | **Late and very late events** | ~3% arrive 1–5 min late; ~0.5% arrive 30–60 min late | Late events kept (within the 10-minute watermark); very late events dropped by the stream, then recovered by the batch backfill from Bronze | `silver_no_data_loss`; `too_late_dropped` before and after backfill |
| 6 | **Redpanda broker crash** | The platform runs on Redpanda instead of Kafka ([docker-compose.redpanda.yml](../docker-compose.redpanda.yml)), and the broker is killed as in scenario 2 | The same as with Kafka, with no code change | Same checks |

## Why It Works

- **Kafka → Bronze:** Spark tracks Kafka offsets in the checkpoint and commits them together with the Delta write, so each message lands exactly once.
- **Bronze → Silver:** the stream reads Delta versions tracked in its checkpoint. The Silver writer uses Delta's idempotent writes (`txnAppId` + `txnVersion` = batch ID), so a batch replayed after a crash is skipped instead of written twice.
- **Silver → Gold:** each batch merges the full totals of the windows it changed, so a replayed batch writes the same values again.
- **Deduplication state** survives restarts in the RocksDB state store inside the checkpoint.
- **Bronze keeps everything**, so any downstream table can be rebuilt with the backfill job.
- **The exact crash window is tested too.** `tests/spark/test_streaming_recovery.py` replays a batch that had written its data but was not yet marked as done, which a randomly timed kill rarely hits.

## Results

From one GitHub Actions run of each crash scenario on 27 December 2026, 100,000 events each at 1,000 per second. Full reports: [streaming_crash.json](../results/recovery/streaming_crash.json), [kafka_crash.json](../results/recovery/kafka_crash.json) and [redpanda_crash.json](../results/recovery/redpanda_crash.json).

| | Streaming app crash | Kafka broker crash | Redpanda broker crash |
|---|---|---|---|
| Messages in the broker at the crash | 39,000 | 36,000 | 36,000 |
| Of those, not yet in Bronze | 9,000 | 5,000 | 3,000 |
| Messages sent → Bronze | 100,000 → 100,000 | 100,000 → 100,000 | 100,000 → 100,000 |
| Producer delivery failures | 0 | 0 | 0 |
| Duplicate rows in Silver (duplicates sent) | 0 (1,952) | 0 (1,964) | 0 (1,942) |
| Valid events lost | 0 | 0 | 0 |
| Malformed sent → quarantined | 501 → 501 | 450 → 450 | 480 → 480 |
| Silver events → counted in Gold | 97,162 → 97,162 | 97,189 → 97,189 | 97,154 → 97,154 |
| Very late events dropped, before → after backfill | 385 → 0 | 397 → 0 | 424 → 0 |
| Silver → Gold after the backfill | 97,547 → 97,547 | 97,586 → 97,586 | 97,578 → 97,578 |
| **Result** | **PASS** | **PASS** | **PASS** |
