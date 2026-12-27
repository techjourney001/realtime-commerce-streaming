"""Delta table schemas, created up front so every pipeline can start in any order."""
from delta.tables import DeltaTable
from pyspark.sql import types as T

from commerce_streaming import config

BRONZE_SCHEMA = T.StructType([
    T.StructField("kafka_key", T.StringType()),
    T.StructField("raw_value", T.StringType()),
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("kafka_ts", T.TimestampType()),
    T.StructField("bronze_ts", T.TimestampType()),
])

SILVER_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("product_id", T.StringType()),
    T.StructField("search_query", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("event_ts", T.TimestampType()),
    T.StructField("event_date", T.DateType()),
    T.StructField("kafka_ts", T.TimestampType()),
    T.StructField("bronze_ts", T.TimestampType()),
    T.StructField("silver_ts", T.TimestampType()),
    T.StructField("ingest_mode", T.StringType()),     # stream or backfill
])

QUARANTINE_SCHEMA = T.StructType([
    T.StructField("raw_value", T.StringType()),
    T.StructField("rejection_reason", T.StringType()),
    T.StructField("kafka_ts", T.TimestampType()),
    T.StructField("bronze_ts", T.TimestampType()),
    T.StructField("quarantine_ts", T.TimestampType()),
])

GOLD_MINUTE_SCHEMA = T.StructType([
    T.StructField("window_start", T.TimestampType()),
    T.StructField("window_end", T.TimestampType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("events", T.LongType()),
    T.StructField("users", T.LongType()),
    T.StructField("revenue", T.DoubleType()),
])

SILVER_COLUMNS = [f.name for f in SILVER_SCHEMA.fields]


def create_tables(spark) -> None:
    for path, schema, partitions in [
        (config.BRONZE, BRONZE_SCHEMA, []),
        (config.SILVER, SILVER_SCHEMA, ["event_date"]),
        (config.QUARANTINE, QUARANTINE_SCHEMA, []),
        (config.GOLD_MINUTE, GOLD_MINUTE_SCHEMA, []),
    ]:
        builder = DeltaTable.createIfNotExists(spark).location(path).addColumns(schema)
        if partitions:
            builder = builder.partitionedBy(*partitions)
        builder.execute()
