import os
from dotenv import load_dotenv

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, LongType
from pyspark.sql.functions import (
    from_json,
    col,
    window,
    avg,
    stddev,
    to_timestamp,
    min,
    max,
    expr,
    coalesce,
)

load_dotenv()

spark = SparkSession.builder.appName('CryptoKafkaProcessor').getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


bootstrap_servers = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
topic = os.environ.get('KAFKA_TOPIC', 'crypto-stream')

window_duration = os.environ.get('SPARK_WINDOW_DURATION', '10 seconds')
slide_duration = os.environ.get('SPARK_SLIDE_DURATION', '5 seconds')
watermark_delay = os.environ.get('SPARK_WATERMARK', '30 seconds')
checkpoint_dir = os.environ.get(
    'SPARK_CHECKPOINT_DIR',
    os.path.join(os.getcwd(), '.checkpoints', 'crypto_kafka_console'),
)

output_dir = os.environ.get(
    'SPARK_OUTPUT_DIR',
    os.path.join(os.getcwd(), '.output', 'crypto_agg'),
)

trigger_interval = os.environ.get('SPARK_TRIGGER_INTERVAL', '5 seconds')

enable_console = os.environ.get('SPARK_CONSOLE', '0').strip().lower() in {
    '1',
    'true',
    'yes',
    'y',
}

df_kafka = (
    spark.readStream.format('kafka')
    .option('kafka.bootstrap.servers', bootstrap_servers)
    .option('subscribe', topic)
    .option('startingOffsets', 'latest')
    .load()
)

schema = (
    StructType()
    .add('time', StringType())
    .add('price', StringType())
    .add('symbol', StringType())
    .add('best_bid', StringType())
    .add('best_ask', StringType())
    .add('last_size', StringType())
    .add('sequence', LongType())
    .add('trade_id', LongType())
)

df = (
    df_kafka.selectExpr('CAST(value AS STRING) AS json_str')
    .select(from_json(col('json_str'), schema).alias('data'))
    .select('data.*')
)

df = (
    df.withColumn('price', col('price').cast('double'))
    .withColumn('best_bid', col('best_bid').cast('double'))
    .withColumn('best_ask', col('best_ask').cast('double'))
    .withColumn('last_size', col('last_size').cast('double'))
)

event_time = coalesce(
    to_timestamp(col('time'), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSX"),
    to_timestamp(col('time'), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
    to_timestamp(col('time'), "yyyy-MM-dd'T'HH:mm:ssX"),
)

df = df.withColumn('event_time', event_time).filter(
    col('event_time').isNotNull() & col('symbol').isNotNull() & col('price').isNotNull()
)

analyzed_df = (
    df.withWatermark('event_time', watermark_delay)
    .groupBy(window(col('event_time'), window_duration, slide_duration), col('symbol'))
    .agg(
        expr('count(1)').alias('tick_count'),
        avg('price').alias('avg_price'),
        min('price').alias('min_price'),
        max('price').alias('max_price'),
        stddev('price').alias('stddev_price'),
        expr('percentile_approx(price, 0.5)').alias('median_price'),
        expr('min_by(price, event_time)').alias('first_price'),
        expr('max_by(price, event_time)').alias('last_price'),
        expr(
            'avg(CASE WHEN best_ask IS NOT NULL AND best_bid IS NOT NULL '
            'THEN (best_ask - best_bid) ELSE NULL END)'
        ).alias('avg_spread'),
    )
    .withColumn('price_range', expr('max_price - min_price'))
    .withColumn(
        'return_pct',
        expr(
            'CASE '
            'WHEN first_price IS NULL OR last_price IS NULL OR first_price = 0 '
            'THEN NULL '
            'ELSE ((last_price - first_price) / first_price) * 100 '
            'END'
        ),
    )
)

dashboard_df = analyzed_df.select(
    col('symbol'),
    col('window.start').alias('window_start'),
    col('window.end').alias('window_end'),
    col('tick_count'),
    col('avg_price'),
    col('min_price'),
    col('max_price'),
    col('stddev_price'),
    col('median_price'),
    col('avg_spread'),
    col('price_range'),
    col('return_pct'),
)


def write_snapshot(batch_df, epoch_id: int) -> None:
    (
        batch_df.orderBy(col('window_end').desc())
        .coalesce(1)
        .write.mode('overwrite')
        .parquet(output_dir)
    )

query = (
    dashboard_df.writeStream.outputMode('update')
    .foreachBatch(write_snapshot)
    .option('checkpointLocation', checkpoint_dir)
    .trigger(processingTime=trigger_interval)
    .start()
)

if enable_console:
    console_query = (
        analyzed_df.writeStream.outputMode('update')
        .format('console')
        .option('truncate', 'false')
        .option('checkpointLocation', checkpoint_dir + '_console')
        .trigger(processingTime=trigger_interval)
        .start()
    )
    console_query.awaitTermination()

query.awaitTermination()