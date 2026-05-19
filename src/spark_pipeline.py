#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

root = "/tmp/datalake"
schema = StructType([
    StructField("sensor", StringType()),
    StructField("value", FloatType()),
    StructField("unit", StringType()),
    StructField("timestamp", StringType()),
    StructField("source", StringType()),
    StructField("anomaly", BooleanType())
])

spark = SparkSession.builder.appName("SensorStream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

kafka_df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "sensor-events") \
    .option("startingOffsets", "latest") \
    .load()

parsed = kafka_df.select(
    col("key").cast("string").alias("key"),
    from_json(col("value").cast("string"), schema).alias("data")
).select("key", "data.*").filter(col("data").isNotNull())

with_time = parsed.withColumn(
    "event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
).withColumn("ingestion_time", current_timestamp()).filter(col("event_time").isNotNull())

plausible_cond = when(col("sensor") == "temperature", (col("value") >= 10) & (col("value") <= 60)) \
                .when(col("sensor") == "humidity", (col("value") >= 20) & (col("value") <= 100)) \
                .otherwise((col("value") >= 950) & (col("value") <= 1060))

valid = with_time.filter(plausible_cond)

anom_cond = ((col("sensor") == "temperature") & (col("value") > 35)) | \
            ((col("sensor") == "humidity") & (col("value") > 90)) | \
            ((col("sensor") == "pressure") & ((col("value") < 990) | (col("value") > 1030)))

enriched = valid.withColumn("is_anomaly", when(anom_cond, True).otherwise(False))

windowed = enriched.withWatermark("event_time", "2 minutes") \
    .groupBy(window(col("event_time"), "5 minutes"), col("sensor")) \
    .agg(
        avg("value").alias("mean_val"),
        min("value").alias("min_val"),
        max("value").alias("max_val"),
        count("*").alias("cnt"),
        sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anom_cnt")
    ).select(
        col("window.start").alias("win_start"),
        col("window.end").alias("win_end"),
        col("sensor").alias("sensor_type"),
        "mean_val", "min_val", "max_val", "cnt", "anom_cnt"
    )

raw_df = kafka_df.select(
    col("value").cast("string").alias("json_raw"),
    current_timestamp().alias("ingest")
).withColumn("year", year(col("ingest"))) \
 .withColumn("month", month(col("ingest"))) \
 .withColumn("day", dayofmonth(col("ingest"))) \
 .withColumn("hour", hour(col("ingest")))

raw_q = raw_df.writeStream.format("text") \
    .option("path", f"{root}/raw/source=kafka/topic=sensor-events") \
    .option("checkpointLocation", "/tmp/checkpoints/raw") \
    .partitionBy("year", "month", "day", "hour") \
    .outputMode("append").trigger(processingTime="10 seconds").start()

curated_df = enriched.withColumn("year", year(col("event_time"))) \
    .withColumn("month", month(col("event_time"))) \
    .withColumn("day", dayofmonth(col("event_time"))) \
    .select("sensor", "value", "unit", "event_time", "source", "is_anomaly", "year", "month", "day")

curated_q = curated_df.writeStream.format("parquet") \
    .option("path", f"{root}/curated/domain=iot") \
    .option("checkpointLocation", "/tmp/checkpoints/curated") \
    .partitionBy("sensor", "year", "month", "day") \
    .outputMode("append").trigger(processingTime="10 seconds").start()

consume_df = windowed.withColumn("year", year(col("win_start"))) \
    .withColumn("month", month(col("win_start"))) \
    .select("win_start", "win_end", "sensor_type", "mean_val", "min_val", "max_val", "cnt", "anom_cnt", "year", "month")

consume_q = consume_df.writeStream.format("parquet") \
    .option("path", f"{root}/consumption/use_case=sensor_averages") \
    .option("checkpointLocation", "/tmp/checkpoints/consumption") \
    .partitionBy("sensor_type") \
    .outputMode("append").trigger(processingTime="10 seconds").start()

spark.streams.awaitAnyTermination()
