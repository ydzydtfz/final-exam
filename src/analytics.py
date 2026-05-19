from pyspark.sql import SparkSession
import time
import os

spark = SparkSession.builder.appName("Analytics").getOrCreate()
df = spark.read.parquet("/tmp/datalake/curated/domain=iot")
df.createOrReplaceTempView("reads")

q1 = spark.sql("""
    SELECT year, month, day, hour, COUNT(*) as anom_cnt
    FROM (SELECT *, HOUR(event_time) as hour FROM reads WHERE is_anomaly = true)
    GROUP BY year, month, day, hour
    ORDER BY anom_cnt DESC LIMIT 5
""")
print("=== Top 5 hours anomalies ===")
q1.show()
q1.write.csv("outputs/analytics/top5_hours", header=True, mode="overwrite")

q2 = spark.sql("""
    SELECT sensor_type, AVG(value) as mean, MIN(value) as min, MAX(value) as max,
           STDDEV(value) as stddev,
           SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END)*100.0/COUNT(*) as anom_rate
    FROM reads GROUP BY sensor_type
""")
print("=== Per sensor stats ===")
q2.show()
q2.write.csv("outputs/analytics/sensor_stats", header=True, mode="overwrite")

q3 = spark.sql("""
    SELECT year, month, day, AVG(value) as daily_mean, SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) as daily_anom
    FROM reads WHERE sensor_type = 'temperature'
    GROUP BY year, month, day ORDER BY year, month, day
""")
print("=== Temperature daily ===")
q3.show()
q3.write.csv("outputs/analytics/temp_daily", header=True, mode="overwrite")

start_all = time.time()
cnt_all = df.count()
time_all = time.time() - start_all

start_filt = time.time()
cnt_filt = df.filter("sensor_type = 'temperature' AND year = 2026 AND month = 5").count()
time_filt = time.time() - start_filt

print(f"Full scan: {cnt_all} rows, {time_all:.3f}s")
print(f"Filtered: {cnt_filt} rows, {time_filt:.3f}s")
print(f"Speedup: {time_all/time_filt:.2f}x")

os.makedirs("outputs/analytics", exist_ok=True)
with open("outputs/analytics/partition_pruning.txt", "w") as f:
    f.write(f"Full scan time: {time_all:.3f}s\nFiltered time: {time_filt:.3f}s\nSpeedup: {time_all/time_filt:.2f}x")

spark.stop()
