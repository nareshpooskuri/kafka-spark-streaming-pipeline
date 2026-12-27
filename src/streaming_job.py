"""Spark Structured Streaming job: Kafka -> per-minute event counts.

Uses a watermark for late data and dropDuplicates for exactly-once-ish
semantics within the watermark window.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", TimestampType()),
])


def main():
    spark = SparkSession.builder.appName("kafka-spark-streaming").getOrCreate()
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
        .option("subscribe", "events")
        .load()
    )
    events = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
    counts = (
        events.withWatermark("event_time", "10 minutes")
        .dropDuplicates(["event_id", "event_time"])
        .groupBy(F.window("event_time", "1 minute"), "event_type")
        .count()
    )
    query = counts.writeStream.outputMode("update").format("console").start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
