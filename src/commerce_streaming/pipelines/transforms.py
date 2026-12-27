"""Transformations shared by the streaming and batch pipelines (and tested on their own)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from commerce_streaming.contracts import spark_rejection_reason, spark_schema
from commerce_streaming.pipelines.tables import SILVER_COLUMNS


def parse_events(bronze: DataFrame) -> DataFrame:
    """Parse raw JSON from Bronze and attach a rejection reason (null = valid)."""
    parsed = (bronze
              .withColumn("j", F.from_json("raw_value", spark_schema()))
              .select("raw_value", "kafka_ts", "bronze_ts", "j.*")
              .withColumn("event_ts", F.to_timestamp("event_time")))
    return (parsed
            .withColumn("rejection_reason", spark_rejection_reason())
            .withColumn("event_date", F.to_date("event_ts")))


def to_silver(valid: DataFrame, ingest_mode: str) -> DataFrame:
    return (valid.withColumn("silver_ts", F.current_timestamp())
            .withColumn("ingest_mode", F.lit(ingest_mode))
            .select(*SILVER_COLUMNS))


def to_quarantine(invalid: DataFrame) -> DataFrame:
    return invalid.select("raw_value", "rejection_reason", "kafka_ts", "bronze_ts",
                          F.current_timestamp().alias("quarantine_ts"))


def minute_metrics(silver: DataFrame) -> DataFrame:
    revenue = F.when(F.col("event_type") == "order", F.col("price") * F.col("quantity"))
    return (silver.groupBy(F.window("event_ts", "1 minute"), "event_type")
            .agg(F.count("*").alias("events"),
                 F.approx_count_distinct("user_id").alias("users"),
                 F.round(F.coalesce(F.sum(revenue), F.lit(0.0)), 2).alias("revenue"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "event_type", "events", "users", "revenue"))


def daily_metrics(silver: DataFrame) -> DataFrame:
    revenue = F.when(F.col("event_type") == "order", F.col("price") * F.col("quantity"))
    sessions = silver.groupBy("event_date", "session_id").agg(
        F.max((F.col("event_type") == "order").cast("int")).alias("has_order"))
    session_stats = sessions.groupBy("event_date").agg(
        F.count("*").alias("sessions"), F.sum("has_order").alias("converting_sessions"))
    events = silver.groupBy("event_date").agg(
        F.count("*").alias("events"),
        F.countDistinct("user_id").alias("active_users"),
        F.sum((F.col("event_type") == "page_view").cast("int")).alias("page_views"),
        F.sum((F.col("event_type") == "search").cast("int")).alias("searches"),
        F.sum((F.col("event_type") == "add_to_cart").cast("int")).alias("add_to_carts"),
        F.sum((F.col("event_type") == "order").cast("int")).alias("orders"),
        F.round(F.coalesce(F.sum(revenue), F.lit(0.0)), 2).alias("revenue"))
    return (events.join(session_stats, "event_date")
            .withColumn("session_conversion_rate", F.round(F.col("converting_sessions") / F.col("sessions"), 4))
            .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
            .orderBy("event_date"))
