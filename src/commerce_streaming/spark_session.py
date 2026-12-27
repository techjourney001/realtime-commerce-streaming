"""Create a local Spark session with Delta Lake and the Kafka connector.

Versions must match: PySpark 3.5.8 <-> Delta 3.2.1 <-> spark-sql-kafka 3.5.8 (Scala 2.12).
Running this module downloads the jars once (done during the Docker build).
"""
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"


def get_spark(app_name: str = "commerce-streaming", with_kafka: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.databricks.delta.optimizeWrite.enabled", "false")
    )
    extra = [KAFKA_PACKAGE] if with_kafka else []
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


if __name__ == "__main__":
    s = get_spark("warmup")
    print("Spark", s.version, "ready")
    s.stop()
