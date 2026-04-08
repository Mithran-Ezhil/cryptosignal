from flask import Flask, jsonify
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc
import threading

app = Flask(__name__)

DELTA_BASE = "/opt/spark/work/delta_lake"

spark = (
    SparkSession.builder
    .appName("CryptoSignal-GrafanaAPI")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config(
        "spark.jars.packages",
        "io.delta:delta-spark_2.12:3.1.0"
    )
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

@app.route("/health")
def health():
    return jsonify({"status": "ok"})

@app.route("/ohlcv")
def ohlcv():
    df = (
        spark.read.format("delta").load(f"{DELTA_BASE}/ohlcv")
        .orderBy(desc("window_start"))
        .limit(200)
    )
    rows = df.toJSON().collect()
    import json
    return jsonify([json.loads(r) for r in rows])

@app.route("/anomalies")
def anomalies():
    df = (
        spark.read.format("delta").load(f"{DELTA_BASE}/anomalies")
        .orderBy(desc("detected_at"))
        .limit(100)
    )
    rows = df.toJSON().collect()
    import json
    return jsonify([json.loads(r) for r in rows])

@app.route("/prices/latest")
def latest_prices():
    df = spark.read.format("delta").load(f"{DELTA_BASE}/ohlcv")
    latest = (
        df.groupBy("symbol")
        .agg(
            {"window_start": "max"}
        )
    )
    result = []
    for row in latest.collect():
        symbol = row["symbol"]
        ts = row["max(window_start)"]
        price_row = df.filter(
            (col("symbol") == symbol) & (col("window_start") == ts)
        ).first()
        if price_row:
            result.append({
                "symbol": symbol,
                "close": price_row["close"],
                "volume_usd": price_row["volume_usd"],
                "trade_count": price_row["trade_count"],
                "window_start": str(price_row["window_start"]),
            })
    return jsonify(result)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, debug=False)