# Runbook

How to operate the streaming platform. `app` is the container for one-off jobs.

## Check that it is healthy

```bash
docker compose ps
docker compose run --rm app python -m commerce_streaming.drain --status
```

| Signal | Healthy | If not |
|---|---|---|
| `messages_not_in_bronze` | Goes up and down, close to the messages sent in a few seconds | Growing all the time: the stream is slower than the producers. Look at the batch duration in the Spark UI (port 4040) |
| `bronze_versions_not_in_silver` | 0 to 3 | Growing: Silver is the bottleneck, or it has stopped. See the logs |
| Quarantine table | About 0.5% of the simulated messages | A sudden rise usually means that a producer changed its format. Group the table by `rejection_reason` |

## A container crashed

Start it again: `docker compose up -d kafka streaming`. The streams continue from their checkpoints, and no message is lost or stored twice. This is tested on every pull request ([recovery scenarios](recovery_scenarios.md)). Then wait and verify:

```bash
docker compose run --rm app python -m commerce_streaming.drain
docker compose run --rm app python -m commerce_streaming.verify
```

## Recover events that arrived too late

Run the backfill with the streams stopped. It rebuilds Silver from Bronze, then per-minute Gold. It can be repeated safely.

```bash
docker compose stop streaming
docker compose run --rm app python -m commerce_streaming.batch backfill --date 2026-12-09
docker compose run --rm app python -m commerce_streaming.batch gold_daily
docker compose start streaming
```

## The Bronze stream reports lost data

Kafka deleted messages (after 7 days) before Bronze had read them. The stream stops on purpose, so that the gap is not hidden. Compare the offsets in the error with the last offsets in Bronze, and have the producer send the missing period again. Silver removes only copies that arrive within the 10-minute watermark, so run a backfill afterwards.

## Never do this

- **Delete only one checkpoint.** Without the Bronze checkpoint, every message in Kafka is read again. Without the Silver checkpoint, batch numbers start again at 0, and Delta skips the new batches because it has already seen those numbers.
- **Run the backfill while Silver is running.** Both write to the same table.

To start again from nothing in a test environment, stop the streams and run `python -m commerce_streaming.reset`. It deletes all tables, checkpoints and the topic.

## Change the event contract

1. Add a new version, such as `contracts/events_v3.json`. CI checks a new version against the old one with `python -m commerce_streaming.check_schema <old> <new>`; add the pair to `ci.yml`.
2. Deploy the consumers with the new contract (`CONTRACT_PATH` in `config.py`) before any producer sends the new fields.
