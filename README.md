# Crypto Stream Dashboard

A minimal end-to-end streaming demo:

- `kafka_producer.py`: Streams live Coinbase Exchange ticker updates over WebSocket and publishes them to Kafka.
- `crypto_process.py`: Spark Structured Streaming job that reads the Kafka topic, computes windowed aggregates, and writes a Parquet snapshot.
- `dashboard.py`: Streamlit dashboard that polls the Parquet snapshot and charts metrics.

## Prerequisites

- Python 3.10+ (recommended)
- A running Kafka broker (defaults to `localhost:9092`)
- Apache Spark installed locally (the PySpark job is intended to be run via `spark-submit`)

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Configuration

All components are configured via environment variables.

Common:

- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `KAFKA_TOPIC` (default: `crypto-stream`)

Spark processor:

- `SPARK_WINDOW_DURATION` (default: `10 seconds`)
- `SPARK_SLIDE_DURATION` (default: `5 seconds`)
- `SPARK_WATERMARK` (default: `30 seconds`)
- `SPARK_CHECKPOINT_DIR` (default: `./.checkpoints/crypto_kafka_console`)
- `SPARK_OUTPUT_DIR` (default: `./.output/crypto_agg`)
- `SPARK_TRIGGER_INTERVAL` (default: `5 seconds`)
- `SPARK_CONSOLE` (default: `0`)

Dashboard:

- `DASHBOARD_DATA_DIR` (default: `./.output/crypto_agg`)
- `DASHBOARD_REFRESH_SECONDS` (default: `5`)

Optional: create a `.env` file in the repo root and put variables there.

## Run

### 1) Start Kafka

Ensure your Kafka broker is running and reachable.

Create the topic (example):

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic crypto-stream --partitions 1 --replication-factor 1
```

### 2) Start the producer (Coinbase WebSocket → Kafka)

```bash
python kafka_producer.py
```

### 3) Start the Spark processor (Kafka → Parquet snapshot)

Run using `spark-submit` and include the Spark-Kafka connector package.

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:<spark-version> \
  crypto_process.py
```

Notes:
- Replace `<spark-version>` with your local Spark version (for example, `3.5.1`).
- Java must be installed and compatible with your Spark distribution.

### 4) Start the dashboard (Parquet snapshot → Streamlit)

```bash
streamlit run dashboard.py
```

Open the URL Streamlit prints (usually `http://localhost:8501`).

## Troubleshooting

- If Spark fails with Kafka class-not-found errors, the connector package/version does not match your Spark build.
- If the dashboard shows no data, confirm Spark is writing Parquet to `.output/crypto_agg` and that the directory is readable.
