from pyspark.sql import SparkSession

DELTA_BASE = "/opt/spark/work/delta_lake"

spark = (
    SparkSession.builder
    .appName("CryptoSignal-Verify")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config(
        "spark.jars.packages",
        "io.delta:delta-spark_2.12:3.1.0"
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("\n=== OHLCV table (latest 10 rows) ===")
ohlcv = spark.read.format("delta").load(f"{DELTA_BASE}/ohlcv")
ohlcv.orderBy("window_start", ascending=False).show(10, truncate=False)
print(f"Total OHLCV rows: {ohlcv.count()}")

print("\n=== Anomalies table ===")
anomalies = spark.read.format("delta").load(f"{DELTA_BASE}/anomalies")
anomalies.orderBy("detected_at", ascending=False).show(20, truncate=False)
print(f"Total anomalies detected: {anomalies.count()}")

spark.stop()