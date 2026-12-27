"""The three streaming pipelines.

  bronze      Kafka -> Bronze Delta. Raw messages exactly as received, plus Kafka metadata.
  silver      Bronze -> Silver Delta. Parse, validate against the data contract, quarantine bad
              records, deduplicate by event_id within a 10-minute watermark.
  gold_minute Silver -> Gold Delta. Events, users and revenue per event type per 1-minute window.
              Each batch updates the windows it changed, so late events correct earlier totals.

Exactly-once: Kafka offsets and Delta versions are tracked in checkpoints. A batch re-run after a crash
is skipped by the Silver writer (Delta idempotent writes: txnAppId + txnVersion), and in Gold it merges
the same totals again.
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from commerce_streaming import config
from commerce_streaming.pipelines import transforms


def _checkpoint(name: str) -> str:
    return str(config.CHECKPOINTS / name)


def start_bronze(spark):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
           .option("subscribe", config.TOPIC)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "true")          # stop, rather than skip messages Kafka no longer has
           .option("maxOffsetsPerTrigger", 200_000)
           .load())
    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("bronze_ts"),
    )
    return (bronze.writeStream.format("delta").outputMode("append")
            .option("checkpointLocation", _checkpoint("bronze"))
            .trigger(processingTime=config.TRIGGER)
            .queryName("bronze").start(config.BRONZE))


def start_silver(spark):
    parsed = transforms.parse_events(spark.readStream.format("delta").load(config.BRONZE))

    invalid = parsed.filter(F.col("rejection_reason").isNotNull())
    quarantine_q = (transforms.to_quarantine(invalid).writeStream.format("delta").outputMode("append")
                    .option("checkpointLocation", _checkpoint("quarantine"))
                    .trigger(processingTime=config.TRIGGER)
                    .queryName("quarantine").start(config.QUARANTINE))

    valid = (parsed.filter(F.col("rejection_reason").isNull())
             .withWatermark("event_ts", config.WATERMARK)
             .dropDuplicatesWithinWatermark(["event_id"]))

    def write_batch(batch_df, batch_id: int) -> None:
        (transforms.to_silver(batch_df, "stream").write.format("delta").mode("append")
         .option("txnAppId", "silver_stream")       # idempotent: a replayed batch is skipped
         .option("txnVersion", batch_id)
         .save(config.SILVER))

    silver_q = (valid.writeStream.foreachBatch(write_batch)
                .option("checkpointLocation", _checkpoint("silver"))
                .trigger(processingTime=config.TRIGGER)
                .queryName("silver").start())
    return [silver_q, quarantine_q]


def start_gold_minute(spark):
    # skipChangeCommits: a backfill rewrites Silver and rebuilds this table itself (batch.py).
    # Same watermark as Silver, so Gold counts every event that Silver kept.
    silver = (spark.readStream.format("delta").option("skipChangeCommits", "true").load(config.SILVER)
              .withWatermark("event_ts", config.WATERMARK))

    def merge_batch(batch_df, batch_id: int) -> None:
        (DeltaTable.forPath(spark, config.GOLD_MINUTE).alias("t")
         .merge(batch_df.alias("s"), "t.window_start = s.window_start AND t.event_type = s.event_type")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

    return (transforms.minute_metrics(silver).writeStream.foreachBatch(merge_batch).outputMode("update")
            .option("checkpointLocation", _checkpoint("gold_minute"))
            .trigger(processingTime=config.GOLD_TRIGGER)
            .queryName("gold_minute").start())
