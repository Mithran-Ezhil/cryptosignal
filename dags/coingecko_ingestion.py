import os
import time
import requests
import snowflake.connector
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

# ── Config ────────────────────────────────────────────────────────────────────
COINS = {
    "bitcoin":  "BTC-USD",
    "ethereum": "ETH-USD",
    "solana":   "SOL-USD",
}

SNOWFLAKE_CONN = {
    "account":   os.environ["SNOWFLAKE_ACCOUNT"],
    "user":      os.environ["SNOWFLAKE_USER"],
    "password":  os.environ["SNOWFLAKE_PASSWORD"],
    "database":  os.environ["SNOWFLAKE_DATABASE"],
    "warehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
    "schema":    os.environ["SNOWFLAKE_SCHEMA"],
}

# ── Tasks ─────────────────────────────────────────────────────────────────────
def extract_coingecko(**context):
    """
    Pull last 365 days of daily OHLCV from CoinGecko for each coin.
    Stores raw data in XCom for the load task to pick up.
    """
    end   = int(datetime.now(tz=timezone.utc).timestamp())
    start = int((datetime.now(tz=timezone.utc) - timedelta(days=365)).timestamp())

    all_records = []

    for coin_id, symbol in COINS.items():
        url = (
            f"https://api.coingecko.com/api/v3/coins/{coin_id}/market_chart/range"
            f"?vs_currency=usd&from={start}&to={end}"
        )
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        data = resp.json()

        prices     = data.get("prices", [])
        volumes    = data.get("total_volumes", [])
        market_cap = data.get("market_caps", [])

        for i, (ts, close) in enumerate(prices):
            price_date = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).date().isoformat()
            vol        = volumes[i][1]    if i < len(volumes)    else None
            mcap       = market_cap[i][1] if i < len(market_cap) else None

            all_records.append({
                "coin_id":        coin_id,
                "price_date":     price_date,
                "close_price":    close,
                "volume_usd":     vol,
                "market_cap_usd": mcap,
            })

        print(f"Extracted {len(prices)} rows for {coin_id}")
        time.sleep(2)  # respect rate limit between coins

    # push to XCom so load task can access it
    context["ti"].xcom_push(key="records", value=all_records)
    print(f"Total records extracted: {len(all_records)}")


def load_to_snowflake(**context):
    """
    Load extracted records into cryptosignal.raw.coingecko_ohlcv.
    Uses MERGE to avoid duplicates on re-runs.
    """
    records = context["ti"].xcom_pull(key="records", task_ids="extract_coingecko")
    if not records:
        raise ValueError("No records received from extract task")

    conn = snowflake.connector.connect(**SNOWFLAKE_CONN)
    cur  = conn.cursor()
    cur.execute("USE DATABASE cryptosignal")
    cur.execute("USE SCHEMA raw")

    # create temp staging table for this run
    cur.execute("""
        CREATE TEMPORARY TABLE IF NOT EXISTS raw.coingecko_ohlcv_stage (
            coin_id         VARCHAR,
            price_date      DATE,
            close_price     FLOAT,
            volume_usd      FLOAT,
            market_cap_usd  FLOAT
        )
    """)

    # bulk insert into staging
    cur.executemany(
        """
        INSERT INTO raw.coingecko_ohlcv_stage
            (coin_id, price_date, close_price, volume_usd, market_cap_usd)
        VALUES (%s, %s, %s, %s, %s)
        """,
        [(r["coin_id"], r["price_date"], r["close_price"],
          r["volume_usd"], r["market_cap_usd"]) for r in records]
    )

    # merge into target — avoids duplicate rows on re-runs
    cur.execute("""
        MERGE INTO raw.coingecko_ohlcv AS target
        USING raw.coingecko_ohlcv_stage AS source
            ON target.coin_id = source.coin_id
           AND target.price_date = source.price_date
        WHEN NOT MATCHED THEN INSERT (
            coin_id, price_date, close_price, volume_usd, market_cap_usd
        ) VALUES (
            source.coin_id, source.price_date, source.close_price,
            source.volume_usd, source.market_cap_usd
        )
    """)

    conn.commit()
    cur.close()
    conn.close()
    print(f"Loaded {len(records)} records into coingecko_ohlcv")


def validate_load(**context):
    """Check that rows actually landed in Snowflake."""
    conn = snowflake.connector.connect(**SNOWFLAKE_CONN)
    cur  = conn.cursor()
    cur.execute("USE DATABASE cryptosignal")
    cur.execute("USE SCHEMA raw")
    cur.execute("SELECT COUNT(*) FROM raw.coingecko_ohlcv")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()
    print(f"Total rows in coingecko_ohlcv: {count}")
    if count == 0:
        raise ValueError("Validation failed — no rows in coingecko_ohlcv")


# ── DAG definition ────────────────────────────────────────────────────────────
default_args = {
    "owner":            "cryptosignal",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="coingecko_ingestion",
    description="Nightly CoinGecko OHLCV ingestion into Snowflake",
    schedule_interval="0 1 * * *",   # 1am UTC every day
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["cryptosignal", "ingestion"],
) as dag:

    extract = PythonOperator(
        task_id="extract_coingecko",
        python_callable=extract_coingecko,
    )

    load = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_to_snowflake,
    )

    validate = PythonOperator(
        task_id="validate_load",
        python_callable=validate_load,
    )

    extract >> load >> validate