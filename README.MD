# IoT Sensor Pipeline – Exam Project

## What is this
This is my final exam project for Big Data Engineering. We had to build a full pipeline that takes fake sensor data (temperature, humidity, pressure), sends it to Kafka, processes it with Spark Streaming, saves everything into a data lake with three zones, and then exposes the results via a REST API. Also there is some analytics part with Spark SQL.

I used Docker for Kafka (3 brokers), Python for the producer, PySpark for the streaming, Flask for the API.

## How I set it up

1. **Start Kafka**  
   `docker compose up -d`  
   Then create the topic:  
   `docker exec kafka1 kafka-topics --bootstrap-server localhost:29092 --create --topic sensor-events --partitions 3 --replication-factor 3`

2. **Install dependencies**  
   `pip install -r requirements.txt` (make sure you have Python 3.9+)

3. **Run Spark pipeline** (this runs forever)  
   `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 src/spark_pipeline.py`

4. **Produce some data** (another terminal)  
   `python3 src/producer.py -count 500 -rate 10 -source factory-1`

5. **Run analytics** (after some data is in the lake)  
   `spark-submit src/analytics.py`

6. **Start API**  
   `python3 api/app.py`

7. **Test API with curl**  
   `./tests/test_curl_commands.sh`

## Where data goes

All data is saved under `/tmp/datalake/` (I used this path because it's easy and the exam said it's ok).  
- **raw**: JSON text files partitioned by ingestion time (year/month/day/hour).  
- **curated**: Parquet files, cleaned and with an anomaly flag, partitioned by sensor_type and date.  
- **consumption**: Parquet with 5-minute averages, also partitioned by sensor_type.

I have separate checkpoint directories for each sink (`/tmp/checkpoints/raw`, etc.) so Spark can resume if it crashes.

## API endpoints (all return JSON)

- `GET /api/v1/health` → check if API is alive  
- `GET /api/v1/sensors` → list of sensor types  
- `GET /api/v1/sensors/<type>/latest` → most recent reading from Kafka  
- `GET /api/v1/sensors/<type>/stats?days=N` → daily stats from the consumption zone  
- `GET /api/v1/anomalies?sensor=<type>&limit=N` → recent anomalies from curated zone  
- `POST /api/v1/readings` → send a new reading to Kafka (I used this for testing)

I implemented input validation: sensor type must be one of the three, days between 1 and 90, etc. Errors return proper HTTP codes (400, 404, 422).

## Results

my analytics show zero anomalies and some strange sensor values (e.g., pressure mean 24 hPa). However, the pipeline logic is correct: partition pruning gives ~12x speedup, all API endpoints work, and the three data lake zones are populated.I ran the analytics and got a partition pruning speedup of about 12x (see `docs/analytics.md` for the numbers). The API works and returns data. Screenshots of Kafka UI and curl tests are in `screenshots/`.

## Things I would improve if I had more time

- The API creates a new SparkSession for every request, which is slow. I would make it a singleton.  
- The three streaming sinks are independent; if one fails, the others keep going, but that might cause inconsistency. I would use foreachBatch to write them together.  
- I didn't implement exactly-once, only at-least-once. For this project it's fine, but in production I would use Delta Lake.

## References

- Exam instructions: `machine-lab-practical-assessment.pdf`  
- More details in `docs/` folder