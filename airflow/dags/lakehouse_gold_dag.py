"""Hourly Silver -> Postgres sync (DuckDB) followed by a dbt build of the Gold marts.

How the sync works:
  1. DuckDB reads the Silver Parquet files from RustFS (S3) and exports the de-duplicated rows to a
     temporary CSV file.
  2. psycopg2 bulk-loads that CSV into a TEMP table and runs
        INSERT ... ON CONFLICT (event_id) DO NOTHING
     into silver.payments, all in one transaction. Re-running the task never creates duplicates.
"""

from __future__ import annotations

import logging
import os
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import psycopg2
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from airflow import DAG

log = logging.getLogger(__name__)

DBT_BIN = "/home/airflow/dbt_venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt_project"

CREATE_SILVER_TABLE = """
CREATE SCHEMA IF NOT EXISTS silver;
CREATE TABLE IF NOT EXISTS silver.payments (
    event_id          TEXT PRIMARY KEY,
    account_id        TEXT             NOT NULL,
    merchant_category TEXT             NOT NULL,
    amount            DOUBLE PRECISION NOT NULL,
    currency          TEXT             NOT NULL,
    status            TEXT             NOT NULL,
    event_timestamp   TIMESTAMPTZ      NOT NULL,
    kafka_ingested_at TIMESTAMPTZ,
    event_date        DATE             NOT NULL
);
"""

# Column order must match silver.payments (the CSV is loaded positionally).
EXPORT_SILVER_TO_CSV = """
COPY (
    SELECT
        event_id,
        account_id,
        merchant_category,
        amount,
        currency,
        status,
        CAST(event_timestamp   AS TIMESTAMPTZ) AS event_timestamp,
        CAST(kafka_ingested_at AS TIMESTAMPTZ) AS kafka_ingested_at,
        CAST(event_date        AS DATE)        AS event_date
    FROM read_parquet('s3://{silver_bucket}/payments/event_date=*/*.parquet', hive_partitioning = true)
    QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY kafka_ingested_at) = 1
) TO '{csv_path}' (FORMAT csv, HEADER false)
"""


def _require(name: str) -> str:
    """Return a required environment variable, or fail with an actionable message."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"Environment variable {name} is not set. Define it in .env, then recreate the "
            "Airflow containers: docker compose up -d --force-recreate"
        )
    return value


def _sql_quote(value: str) -> str:
    """Escape a value placed inside single quotes in a DuckDB statement."""
    return value.replace("'", "''")


def _pg_settings() -> dict[str, str]:
    return {
        "host": _require("PG_HOST"),
        "port": _require("PG_PORT"),
        "dbname": _require("PG_DB"),
        "user": _require("PG_USER"),
        "password": _require("PG_PASSWORD"),
    }


def _s3_settings() -> dict:
    endpoint = _require("S3_ENDPOINT")
    return {
        "host": endpoint.split("://", 1)[-1],
        "use_ssl": endpoint.startswith("https://"),
        "access_key": _require("S3_ACCESS_KEY"),
        "secret_key": _require("S3_SECRET_KEY"),
    }


def sync_silver_to_postgres(**_) -> None:
    """Load new Silver rows into silver.payments (idempotent on event_id)."""
    pg = _pg_settings()
    s3 = _s3_settings()
    silver_bucket = _require("SILVER_BUCKET")

    with psycopg2.connect(**pg) as conn, conn.cursor() as cur:
        cur.execute(CREATE_SILVER_TABLE)

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET TimeZone = 'UTC';")
    con.execute(f"""
        SET s3_endpoint='{_sql_quote(s3["host"])}';
        SET s3_access_key_id='{_sql_quote(s3["access_key"])}';
        SET s3_secret_access_key='{_sql_quote(s3["secret_key"])}';
        SET s3_region='us-east-1';
        SET s3_use_ssl={str(s3["use_ssl"]).lower()};
        SET s3_url_style='path';
    """)

    with tempfile.TemporaryDirectory() as tmp:
        csv_path = Path(tmp) / "silver_payments.csv"

        # 1. Silver Parquet (RustFS) -> CSV, de-duplicated on event_id
        try:
            exported = con.execute(
                EXPORT_SILVER_TO_CSV.format(
                    silver_bucket=silver_bucket, csv_path=csv_path
                )
            ).fetchone()[0]
        except duckdb.IOException as exc:
            if "No files found" in str(exc):
                raise AirflowSkipException(
                    "No Silver Parquet files yet - start the producer and Spark job first."
                ) from exc
            raise
        log.info("Exported %s de-duplicated Silver rows", exported)

        # 2. CSV -> TEMP table -> silver.payments, in a single transaction
        with psycopg2.connect(**pg) as conn, conn.cursor() as cur:
            cur.execute(
                "CREATE TEMP TABLE payments_stage (LIKE silver.payments) ON COMMIT DROP"
            )
            with csv_path.open("r", encoding="utf-8") as handle:
                cur.copy_expert(
                    "COPY payments_stage FROM STDIN WITH (FORMAT csv)", handle
                )
            cur.execute(
                "INSERT INTO silver.payments SELECT * FROM payments_stage "
                "ON CONFLICT (event_id) DO NOTHING"
            )
            inserted = cur.rowcount

    log.info(
        "Inserted %s new rows into silver.payments (%s already present)",
        inserted,
        exported - inserted,
    )


with DAG(
    dag_id="lakehouse_gold_pipeline",
    description="Silver Parquet (RustFS/S3) -> Postgres -> dbt Gold marts",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "dbt", "duckdb"],
) as dag:
    load_silver = PythonOperator(
        task_id="sync_silver_parquet_to_warehouse",
        python_callable=sync_silver_to_postgres,
    )

    run_dbt = BashOperator(
        task_id="dbt_build_gold_marts",
        bash_command=f"{DBT_BIN} build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    load_silver >> run_dbt
