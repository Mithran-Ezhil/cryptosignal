from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, avg, stddev, count,
    first, last, max as spark_max, min as spark_min,
    sum as spark_sum, current_timestamp, lit, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType, TimestampType
)

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = "kafka:29092"          # container-to-container
TOPIC           = "crypto_trades"
DELTA_BASE      = "/opt/spark/work/delta_lake"
OHLCV_PATH      = f"{DELTA_BASE}/ohlcv"
ANOMALY_PATH    = f"{DELTA_BASE}/anomalies"
CHECKPOINT_BASE = f"{DELTA_BASE}/checkpoints"

# ── Spark session ─────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("CryptoSignal-Streaming")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config(
        "spark.jars.packages",
        "io.delta:delta-spark_2.12:3.1.0,"
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    )
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ── Schema ────────────────────────────────────────────────────────────────────
# Must match exactly what producer.py writes into Kafka
trade_schema = StructType([
    StructField("event_time",  StringType(),  True),
    StructField("symbol",      StringType(),  True),
    StructField("trade_id",    StringType(),  True),
    StructField("price",       DoubleType(),  True),
    StructField("quantity",    DoubleType(),  True),
    StructField("side",        StringType(),  True),
    StructField("ingested_at", StringType(),  True),
])

# ── Read from Kafka ───────────────────────────────────────────────────────────
# Kafka delivers every message as bytes in a "value" column.
# We cast to string then parse the JSON using our schema above.
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")   # only new messages from now
    .option("failOnDataLoss", "false")     # don't crash if offsets expire
    .load()
)

trades = (
    raw_stream
    .select(from_json(col("value").cast("string"), trade_schema).alias("d"))
    .select("d.*")
    .withColumn("event_time",  col("event_time").cast(TimestampType()))
    .withColumn("ingested_at", col("ingested_at").cast(TimestampType()))
    .withColumn("trade_value", col("price") * col("quantity"))
)

# ── Stream 1: 1-minute OHLCV ─────────────────────────────────────────────────
# Tumbling window — each trade belongs to exactly one 1-minute candle.
# withWatermark tells Spark to wait up to 10 min for late-arriving data
# before finalising a window and writing it to Delta.
ohlcv = (
    trades
    .withWatermark("event_time", "10 minutes")
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("symbol")
    )
    .agg(
        first("price").alias("open"),
        spark_max("price").alias("high"),
        spark_min("price").alias("low"),
        last("price").alias("close"),
        spark_sum("quantity").alias("volume"),
        spark_sum("trade_value").alias("volume_usd"),
        count("*").alias("trade_count"),
    )
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("symbol"),
        col("open"), col("high"), col("low"), col("close"),
        col("volume"), col("volume_usd"), col("trade_count"),
        current_timestamp().alias("processed_at"),
    )
)

# ── Stream 2: Anomaly detection on 5-minute sliding windows ──────────────────
# Sliding window — size 5 min, slides every 1 min.
# Each trade belongs to up to 5 windows — catches anomalies
# that span a minute boundary.
#
# Rule 1 — Volume Z-score > 2.0  (volume spike)
# Rule 2 — Price move > 0.5% within the window  (pump or dump)
windowed = (
    trades
    .withWatermark("event_time", "10 minutes")
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("symbol")
    )
    .agg(
        first("price").alias("open"),
        last("price").alias("close"),
        spark_sum("trade_value").alias("volume_usd"),
        count("*").alias("trade_count"),
        avg("trade_value").alias("avg_trade_value"),
        stddev("trade_value").alias("stddev_trade_value"),
    )
)

anomalies = (
    windowed
    .withColumn(
        "price_change_pct",
        ((col("close") - col("open")) / col("open") * 100)
    )
    .withColumn(
        "volume_z_score",
        when(
            col("stddev_trade_value") > 0,
            (col("volume_usd") - col("avg_trade_value")) / col("stddev_trade_value")
        ).otherwise(lit(0.0))
    )
    .withColumn(
        "anomaly_type",
        when(col("volume_z_score") > 2.0, lit("volume_spike"))
        .when(
            (col("price_change_pct") > 0.5) | (col("price_change_pct") < -0.5),
            lit("price_deviation")
        )
        .otherwise(lit(None).cast(StringType()))
    )
    .filter(col("anomaly_type").isNotNull())
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("symbol"),
        col("anomaly_type"),
        col("price_change_pct"),
        col("volume_z_score"),
        col("volume_usd"),
        col("trade_count"),
        current_timestamp().alias("detected_at"),
    )
)

# ── Write OHLCV → Delta Lake ──────────────────────────────────────────────────
ohlcv_query = (
    ohlcv.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/ohlcv")
    .option("path", OHLCV_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

# ── Write anomalies → Delta Lake ──────────────────────────────────────────────
anomaly_query = (
    anomalies.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/anomalies")
    .option("path", ANOMALY_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

# ── Also print anomalies to console for live debugging ───────────────────────
console_query = (
    anomalies.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)

print("\nStreaming started.")
print("Spark UI → http://localhost:4040")
print("Waiting for data... (first results appear after ~2 minutes)\n")

spark.streams.awaitAnyTermination()