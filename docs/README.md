# CryptoSignal

I built CryptoSignal to solve a problem I kept running into when studying data engineering — most portfolio projects are either purely batch or purely streaming, but never both. Real platforms need both. A trading desk wants to know what's happening *right now* and also what happened *over the last year*. So I built a platform that does both simultaneously, using the same crypto data flowing through two different pipelines.

The real-time side ingests live trades from Coinbase, detects volume anomalies in under a minute using PySpark, and surfaces them on a Grafana dashboard. The batch side pulls a year of historical prices and sentiment data nightly via Airflow, transforms it with dbt into a proper star schema in Snowflake, and serves it through Metabase for historical analysis.

## Architecture

![CryptoSignal Architecture](docs/architecture.png)

The platform runs as two parallel pipelines sharing the same domain — crypto market data — but operating at different speeds. The streaming layer catches what's unusual in the moment. The batch layer explains why it happened historically.

**Real-time path:**
Coinbase WebSocket → Python Producer → Kafka → PySpark Structured Streaming → Delta Lake → Grafana

**Batch path:**
CoinGecko API + Fear/Greed Index → Airflow DAGs → Snowflake (raw) → dbt → Snowflake (analytics) → Metabase

## Tech Stack

| Layer | Technology |
|-------|------------|
| Ingestion (real-time) | Coinbase WebSocket API, Apache Kafka |
| Stream processing | PySpark Structured Streaming |
| Stream storage | Delta Lake |
| Ingestion (batch) | Apache Airflow, CoinGecko API, Alternative.me API |
| Batch warehouse | Snowflake |
| Transformation | dbt (staging + mart models) |
| Real-time dashboard | Grafana + Infinity datasource |
| Historical dashboard | Metabase |
| Orchestration | Docker Compose |

## What it does

**Real-time pipeline**

Every trade that executes on Coinbase for BTC, ETH, and SOL gets streamed into a Kafka topic within milliseconds. PySpark reads this topic continuously, aggregates trades into 1-minute OHLCV candles using tumbling windows, and runs two anomaly detection rules on 5-minute sliding windows — a volume Z-score check and a price deviation check. Flagged events land in a Delta Lake anomalies table. The Grafana dashboard queries both tables every 10 seconds via a lightweight Flask API.

**Batch pipeline**

Every night at 1am, two Airflow DAGs fire. One pulls 365 days of daily OHLCV data from CoinGecko for BTC, ETH, and SOL and merges it into Snowflake. The other pulls the Alternative.me Fear & Greed index. After both DAGs complete, dbt runs its transformation models — staging layers clean the raw data, mart models compute 1/7/30-day returns, rolling volatility, and join sentiment against BTC prices to build a next-day return predictor. All 11 dbt tests pass on every run.

## Project Structure

```
cryptosignal/
├── streaming/
│   ├── producer.py           # Coinbase WebSocket → Kafka
│   ├── spark_streaming.py    # PySpark streaming job
│   ├── grafana_api.py        # Flask API for Grafana
│   └── register_tables.py    # Delta Lake table registration
├── dags/
│   ├── coingecko_ingestion.py
│   └── fear_greed_ingestion.py
├── dbt/cryptosignal/
│   └── models/
│       ├── staging/
│       │   ├── stg_coingecko_ohlcv.sql
│       │   └── stg_fear_greed.sql
│       └── marts/
│           ├── dim_coin.sql
│           ├── dim_date.sql
│           ├── fct_daily_prices.sql
│           └── fct_sentiment.sql
├── delta_lake/
├── docker-compose.yml
└── .env
```

## Setup

### Prerequisites
- Docker Desktop
- Python 3.11+
- Snowflake account (free trial works fine)

### Running it locally

```bash
# Clone the repo
git clone https://github.com/yourusername/cryptosignal.git
cd cryptosignal

# Add your Snowflake credentials
cp .env.example .env

# Start everything
docker compose up -d

# Start the Kafka producer (in a separate terminal)
cd streaming
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python producer.py

# Run the Spark streaming job
docker exec -it spark bash
/opt/spark/bin/spark-submit \
  --packages io.delta:delta-spark_2.12:3.1.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/spark/work/streaming/spark_streaming.py

# Run dbt
cd dbt/cryptosignal
dbt run && dbt test
```

### Service URLs

| Service | URL | Login |
|---------|-----|-------|
| Kafka UI | http://localhost:8080 | — |
| Spark UI | http://localhost:4040 | — |
| Airflow | http://localhost:9090 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Metabase | http://localhost:3001 | your setup credentials |

## Data Models

**Streaming (Delta Lake)**
- `ohlcv` — 1-minute candles per symbol with open, high, low, close, volume
- `anomalies` — volume spike and price deviation events with Z-scores

**Batch (Snowflake)**
- `raw.coingecko_ohlcv` — daily prices as loaded by Airflow
- `raw.fear_greed_index` — daily sentiment scores as loaded by Airflow
- `analytics.fct_daily_prices` — cleaned prices with 1/7/30-day returns and 7-day volatility
- `analytics.fct_sentiment` — sentiment joined with BTC price, includes next-day return for correlation analysis
- `analytics.dim_coin` — coin metadata (symbol, name, category, max supply)
- `analytics.dim_date` — date dimension with day of week, month, quarter, is_weekend

## A few things I learned building this

Kafka's partitioning by symbol key was more important than I expected. Guaranteeing that all BTC trades land on the same partition in order meant the Spark streaming job could safely compute rolling statistics without needing to shuffle data across partitions.

The watermark setting in PySpark (`10 minutes`) is a real tradeoff. A longer watermark means more accurate late-data handling but delays when windows finalize. For financial data where you want near-real-time anomaly alerts, 10 minutes is already pushing it — I'd drop it to 2 minutes in production.

dbt's `MERGE` strategy in the Airflow load functions saved me from duplicate data headaches. Because the DAGs run nightly and are set to `catchup=False`, a re-run would otherwise double-count every historical row.