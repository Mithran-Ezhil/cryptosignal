import os
import requests
import snowflake.connector
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

# ── Config ────────────────────────────────────────────────────────────────────
SNOWFLAKE_CONN = {
    "account":   os.environ["SNOWFLAKE_ACCOUNT"],
    "user":      os.environ["SNOWFLAKE_USER"],
    "password":  os.environ["SNOWFLAKE_PASSWORD"],
    "database":  os.environ["SNOWFLAKE_DATABASE"],
    "warehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
    "schema":    os.environ["SNOWFLAKE_SCHEMA"],
}

# ── Tasks ─────────────────────────────────────────────────────────────────────
def extract_fear_greed(**context):
    """
    Pull last 365 days of Fear & Greed index from alternative.me.
    Free API, no key needed.
    Response format:
    {
      "data": [
        {"value": "72", "value_classification": "Greed", "timestamp": "1234567890"},
        ...
      ]
    }
    """
    url  = "https://api.alternative.me/fng/?limit=365&format=json"
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json().get("data", [])

    records = []
    for entry in data:
        score_date = datetime.fromtimestamp(
            int(entry["timestamp"]), tz=timezone.utc
        ).date().isoformat()
        records.append({
            "score_date":  score_date,
            "score":       int(entry["value"]),
            "score_label": entry["value_classification"],
        })

    context["ti"].xcom_push(key="records", value=records)
    print(f"Extracted {len(records)} Fear & Greed records")


def load_to_snowflake(**context):
    """Load Fear & Greed records into cryptosignal.raw.fear_greed_index."""
    records = context["ti"].xcom_pull(key="records", task_ids="extract_fear_greed")
    if not records:
        raise ValueError("No records received from extract task")

    conn = snowflake.connector.connect(**SNOWFLAKE_CONN)
    cur  = conn.cursor()
    cur.execute("USE DATABASE cryptosignal")
    cur.execute("USE SCHEMA raw")

    cur.execute("""
        CREATE TEMPORARY TABLE IF NOT EXISTS raw.fear_greed_stage (
            score_date  DATE,
            score       INTEGER,
            score_label VARCHAR
        )
    """)

    cur.executemany(
        """
        INSERT INTO raw.fear_greed_stage (score_date, score, score_label)
        VALUES (%s, %s, %s)
        """,
        [(r["score_date"], r["score"], r["score_label"]) for r in records]
    )

    cur.execute("""
        MERGE INTO raw.fear_greed_index AS target
        USING raw.fear_greed_stage AS source
            ON target.score_date = source.score_date
        WHEN NOT MATCHED THEN INSERT (
            score_date, score, score_label
        ) VALUES (
            source.score_date, source.score, source.score_label
        )
    """)

    conn.commit()
    cur.close()
    conn.close()
    print(f"Loaded {len(records)} records into fear_greed_index")


def validate_load(**context):
    """Check rows landed in Snowflake."""
    conn = snowflake.connector.connect(**SNOWFLAKE_CONN)
    cur  = conn.cursor()
    cur.execute("USE DATABASE cryptosignal")
    cur.execute("USE SCHEMA raw")
    cur.execute("SELECT COUNT(*) FROM raw.fear_greed_index")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()
    print(f"Total rows in fear_greed_index: {count}")
    if count == 0:
        raise ValueError("Validation failed — no rows in fear_greed_index")


# ── DAG definition ────────────────────────────────────────────────────────────
default_args = {
    "owner":            "cryptosignal",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="fear_greed_ingestion",
    description="Nightly Fear & Greed index ingestion into Snowflake",
    schedule_interval="0 1 * * *",   # 1am UTC every day
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["cryptosignal", "ingestion"],
) as dag:

    extract = PythonOperator(
        task_id="extract_fear_greed",
        python_callable=extract_fear_greed,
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