┌─────────────┐ ┌─────────────────────────────────┐
│ Producer │────▶│ Kafka Cluster (3 brokers) │
│ producer.py│ │ Topic: sensor-events │
└─────────────┘ │ 3 partitions, RF=3, minISR=2 │
└───────────────┬─────────────────┘
│
▼
┌─────────────────────────────────┐
│ Spark Structured Streaming │
│ (spark_pipeline.py) │
│ - JSON parsing │
│ - Outlier filtering │
│ - Anomaly detection (rule-based)│
│ - 5-min tumbling windows, │
│ 2-min watermark │
└───────────────┬─────────────────┘
│
┌─────────────────────────┼─────────────────────────┐
│ │ │
▼ ▼ ▼
┌─────────────┐ ┌─────────────┐ ┌─────────────┐
│ Raw Zone │ │ Curated Zone│ │Consumption │
│ (JSON) │ │ (Parquet) │ │ Zone │
│ partitioned │ │ partitioned │ │ (Parquet) │
│ by ingestion│ │ by sensor │ │ partitioned │
│ hour │ │ + date │ │ by sensor │
└─────────────┘ └─────────────┘ └─────────────┘
│ │
└───────────┬─────────────┘
▼
┌─────────────────────────┐
│ REST API (Flask) │
│ - /health │
│ - /sensors │
│ - /sensors/<type>/latest│
│ - /sensors/<type>/stats│
│ - /anomalies │
│ - /readings (POST) │
└─────────────────────────┘

text

## Component Description
- **Kafka**: 3-broker cluster in KRaft mode, topic `sensor-events` with 3 partitions and replication factor 3. Provides fault-tolerance and ordering per sensor type (key = sensor_type).
- **Spark Streaming**: Reads from Kafka, parses JSON with explicit schema, validates plausible ranges, applies anomaly detection (independent of producer flag), computes 5-minute averages with watermark, and writes to three data lake zones. Checkpoints are stored separately for each sink.
- **Data Lake**: Three zones:
  - **Raw**: Immutable raw JSON, partitioned by ingestion time (year/month/day/hour) for easy replay.
  - **Curated**: Cleaned, enriched data (with `is_anomaly` flag) in Snappy-compressed Parquet, partitioned by `sensor_type/year/month/day` to enable partition pruning.
  - **Consumption**: Precomputed 5-minute window aggregates (mean, min, max, count, anomaly count), partitioned by `sensor_type`.
- **REST API**: Flask-based, exposes real-time (latest Kafka message) and historical (Parquet) data with input validation and proper HTTP status codes.

## Data Flow
1. Producer sends JSON messages to Kafka with key = sensor type.
2. Spark reads continuously, applies transformations, and writes to the three zones.
3. Analytical scripts and API queries read from the Parquet files (curated / consumption).
4. API also publishes new readings back to Kafka (POST endpoint).