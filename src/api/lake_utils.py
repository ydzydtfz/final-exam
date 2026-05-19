from pyspark.sql import SparkSession
import pandas as pd
import os
import logging

logger = logging.getLogger(__name__)
_spark = None

def _get_spark():
    global _spark
    if _spark is None:
        _spark = SparkSession.builder.appName("API_Reader").getOrCreate()
    return _spark

def read_curated(sensor, days=None):
    spark = _get_spark()
    path = f"/tmp/datalake/curated/domain=iot"
    if not os.path.exists(path):
        logger.warning(f"Curated path does not exist: {path}")
        return pd.DataFrame()
    try:
        df = spark.read.parquet(path)
        if sensor:
            df = df.filter(f"sensor_type = '{sensor}'")
        if days:
            from pyspark.sql.functions import col, date_sub, current_date
            df = df.filter(col("event_time") >= date_sub(current_date(), days))
        return df.limit(1000).toPandas()
    except Exception as e:
        logger.error(f"Error reading curated data: {e}")
        return pd.DataFrame()

def read_consumption(sensor, days=None):
    spark = _get_spark()
    path = f"/tmp/datalake/consumption/use_case=sensor_averages/sensor_type={sensor}"
    if not os.path.exists(path):
        logger.warning(f"Consumption path does not exist: {path}")
        return pd.DataFrame()
    try:
        df = spark.read.parquet(path)
        if days:
            from pyspark.sql.functions import col, current_date, date_sub, concat_ws, to_date
            if "win_start" in df.columns:
                df = df.filter(col("win_start") >= date_sub(current_date(), days))
            else:
                df = df.withColumn("date", to_date(concat_ws("-", col("year"), col("month"), col("day"))))
                df = df.filter(col("date") >= date_sub(current_date(), days))
        expected_cols = {
            "avg_value": "mean_val",
            "min_value": "min_val",
            "max_value": "max_val",
            "record_count": "cnt",
            "anomaly_count": "anom_cnt"
        }
        for old, new in expected_cols.items():
            if old in df.columns:
                df = df.withColumnRenamed(old, new)
        return df.limit(1000).toPandas()
    except Exception as e:
        logger.error(f"Error reading consumption data: {e}")
        return pd.DataFrame()

def get_anomalies(sensor=None, limit=100):
    spark = _get_spark()
    path = "/tmp/datalake/curated/domain=iot"
    if not os.path.exists(path):
        return pd.DataFrame()
    try:
        df = spark.read.parquet(path)
        if sensor:
            df = df.filter(f"sensor_type = '{sensor}'")
        df = df.filter("is_anomaly == true").orderBy("event_time", ascending=False).limit(limit)
        available_cols = [c for c in ["sensor_type", "value", "event_time", "source"] if c in df.columns]
        if "source" not in available_cols:
            df = df.withColumn("source", lit("unknown"))
            available_cols.append("source")
        return df.select(available_cols).toPandas()
    except Exception as e:
        logger.error(f"Error reading anomalies: {e}")
        return pd.DataFrame()
