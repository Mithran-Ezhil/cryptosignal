from pyspark.sql import SparkSession

DELTA_BASE = "/opt/spark/work/delta_lake"

spark = (
    SparkSession.builder
    .appName("CryptoSignal-RegisterTables")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config(
        "spark.jars.packages",
        "io.delta:delta-spark_2.12:3.1.0"
    )
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# create database
spark.sql("CREATE DATABASE IF NOT EXISTS cryptosignal")
spark.sql("USE cryptosignal")

# register ohlcv table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS cryptosignal.ohlcv
    USING DELTA
    LOCATION '{DELTA_BASE}/ohlcv'
""")

# register anomalies table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS cryptosignal.anomalies
    USING DELTA
    LOCATION '{DELTA_BASE}/anomalies'
""")

print("Tables registered:")
spark.sql("SHOW TABLES IN cryptosignal").show()

spark.stop()