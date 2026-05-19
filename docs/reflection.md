# Reflection – my design choices and what I learned

## Technical choices (short explanations)

### Partitioning in curated zone
I partitioned by `sensor_type/year/month/day`. Why? Because when I wrote the analytics queries, almost all of them filtered by sensor and a date range. That way Spark only reads the folders it needs. I thought about partitioning only by date, but then a query for a single sensor would still scan all sensor folders. That's wasteful. This way is much faster.

### Spark outputMode
I used `append` everywhere. For raw and curated, new events just get added, no need to update old ones. For the window aggregates, `append` works with watermark – Spark only writes a window when it knows it won't get any more late events (after 2 minutes). I originally tried `update` but it was more complicated and not needed.

### Replication factor and minISR
RF=3 and minISR=2 means I can lose one broker and still not lose data. The exam required it, but also it makes sense for a real system. I set `acks=all` in the producer so that messages are only acknowledged after two replicas have them. That slows things down a bit but it's safer.

### Event_time vs ingestion_time
I used `event_time` (the timestamp from the sensor) for windows and for partitioning in curated/consumption. That's because the business questions are like "what was the temperature at 2pm?" – that's about when the sensor measured it. But for the raw zone, I used `ingestion_time` because I just want to know when Kafka received it, and it's easier to partition by ingestion hour without worrying about out-of-order events.

### End-to-end semantics
I got at-least-once. Kafka's `acks=all` and retries mean a message might be sent twice (if the producer doesn't get an ack). Spark checkpointing makes sure that each microbatch is processed at least once. Exactly-once would be overkill for this project, and I would need something like idempotent writes (e.g., using unique keys). I think it's acceptable.

## Bonus questions (I hope I get extra points)

### 1. Crash after raw but before curated – impact and recovery
If the pipeline crashes after writing raw but before curated, raw data is safe. But the curated and consumption zones will be missing that batch. However, because I have a separate checkpoint for the curated sink, Spark will know which Kafka offsets have been committed to curated. When it restarts, it will read from the last committed offset and reprocess the missing data. So no data loss. Without checkpointing, it would skip those messages.

### 2. Scaling to 50,000 msg/sec – bottlenecks and fixes
First bottleneck is Kafka: 3 partitions is too few. I would increase partitions to maybe 20 and add more brokers. Second is Spark: running locally on one machine won't cut it. I would deploy on a cluster with more executors and increase shuffle partitions. Also the checkpoint I/O would become a bottleneck – I would use faster storage and maybe increase the checkpoint interval. The producer itself might also need to be distributed, but that's less of a problem.

### 3. Kafka vs Parquet data lake as source of truth
Kafka is good for real-time and short retention (e.g., last 24 hours). It's fast for consuming streams, but it's not efficient for big analytical queries. Parquet is great for long-term storage and complex queries because of columnar format and compression. But you can't query Parquet in real-time easily. So I would use Kafka for the "hot" path and Parquet for the "cold" path, with something like a sink connector to move data. In this project, we have both: Kafka for ingestion, Parquet for analytics.

### 4. Broken sensor emitting nonsense for 2 hours – detection and isolation
My anomaly detection rule would flag those values (e.g., temperature >35). They would be marked `is_anomaly=true` in the curated zone. To isolate them without deleting, I could:
- Keep them in the curated table but filter them out in the consumption aggregates.
- Or move them to a separate "quarantine" table while keeping a copy.
- The API could have a parameter `exclude_anomalies=true` by default, so users don't see them unless they want to.

I think it's important not to delete because maybe the sensor really broke and you need to investigate.

### 5. Adding a new sensor type CO2 – what to change
Here's my list:

- `producer.py`: add `co2` to the `sensor_ranges` dict with normal range (e.g., 400-500 ppm) and anomaly limits.
- `spark_pipeline.py`: extend the `plausible` condition and the `anom_cond` for CO2 (e.g., >1000 ppm anomaly).
- `api/app.py`: add `"co2"` to the `allowed` list.
- `lake_utils.py`: nothing, because it's generic.
- `analytics.py`: nothing, because the queries already group by sensor dynamically.
- The data lake will automatically create new folders under `sensor_type=co2`.

That's not too many changes, which shows the design is extensible.

## Limitations and what I would do with two more days

Honestly, I didn't finish all the documentation as well as I wanted. The API could be more robust (right now it creates a Spark session for each request, which is slow). I would make the Spark session a global object. Also, the three streaming sinks are independent – if one fails, the others keep running, but the data might become inconsistent. I would use `foreachBatch` to write all three zones in a single transaction. Finally, I would add proper logging and maybe a small dashboard to show real-time anomalies. But for 3 hours, I'm happy with what I got.

That's all. I hope this shows I understood what I was doing.