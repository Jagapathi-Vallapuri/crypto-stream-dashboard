# Crypto Stream Dashboard

Real-time crypto analytics pipeline:

1) `kafka_producer.py` (Coinbase WebSocket → Kafka)
2) `crypto_process.py` (Kafka → Spark windowed aggregates → Parquet snapshot)
3) `dashboard.py` (Parquet snapshot → Streamlit + Altair charts)

This repo is intentionally small: one producer, one Spark streaming job, and one dashboard.

## Prerequisites

- Python 3.10+ (recommended)
- A running Kafka broker (default: `localhost:9092`)
- Java + Apache Spark (run the Spark job via `spark-submit`)

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Quickstart

In three terminals:

1) Start the producer:

```bash
python kafka_producer.py
```

2) Start the Spark processor (see Spark notes below):

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:<spark-version> \
  crypto_process.py
```

3) Start the dashboard:

```bash
streamlit run dashboard.py
```

## Configuration

All components are configured via environment variables.

You can optionally create a `.env` file in the repo root.

### Common

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | producer, Spark |
| `KAFKA_TOPIC` | `crypto-stream` | producer, Spark |

### Spark Processor

| Variable | Default |
|---|---|
| `SPARK_WINDOW_DURATION` | `10 seconds` |
| `SPARK_SLIDE_DURATION` | `5 seconds` |
| `SPARK_WATERMARK` | `30 seconds` |
| `SPARK_CHECKPOINT_DIR` | `./.checkpoints/crypto_kafka_console` |
| `SPARK_OUTPUT_DIR` | `./.output/crypto_agg` |
| `SPARK_TRIGGER_INTERVAL` | `5 seconds` |
| `SPARK_CONSOLE` | `0` |

### Dashboard

| Variable | Default |
|---|---|
| `DASHBOARD_DATA_DIR` | `./.output/crypto_agg` |
| `DASHBOARD_REFRESH_SECONDS` | `5` |

## Run

### 1) Start Kafka

Ensure your Kafka broker is running and reachable.

Create the topic (example):

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic crypto-stream --partitions 1 --replication-factor 1
```

If you already created the topic, you can ignore “topic already exists” errors.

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
- Replace `<spark-version>` with your Spark version (example: `3.5.1`).
- Spark’s Kafka connector artifact must match:
  - Spark major/minor version
  - Scala version your Spark distribution is built with (commonly `_2.12`)
- If you use Spark built for Scala 2.13, you must use the `_2.13` artifact instead.

### 4) Start the dashboard (Parquet snapshot → Streamlit)

```bash
streamlit run dashboard.py
```

Open the URL Streamlit prints (usually `http://localhost:8501`).

## Troubleshooting

- Spark fails with Kafka class-not-found errors:
  - The connector package is missing or doesn’t match your Spark/Scala version.
  - Re-run `spark-submit` with the correct `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:<spark-version>`.
- Producer runs but Spark shows no rows:
  - Confirm the producer and Spark use the same `KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_TOPIC`.
  - Confirm the Kafka topic exists.
- Dashboard shows “No aggregate data found yet”:
  - Confirm Spark is writing to `SPARK_OUTPUT_DIR` (default: `./.output/crypto_agg`).
  - Confirm the dashboard reads from the same directory (`DASHBOARD_DATA_DIR`).
