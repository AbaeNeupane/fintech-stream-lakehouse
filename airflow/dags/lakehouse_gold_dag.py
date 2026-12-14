"""Hourly Silver -> Postgres sync (DuckDB) followed by a dbt build of the Gold marts.

Every connection setting is read from environment variables (PG_*, S3_*, SILVER_BUCKET).
docker-compose injects them into the Airflow containers from your .env file, so no host,
user, password or key is written in this file.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import duckdb
import psycopg2
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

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

INCREMENTAL_INSERT = """
INSERT INTO pg.silver.payments
SELECT
    s.event_id,
    s.account_id,
    s.merchant_category,
    s.amount,
    s.currency,
    s.status,
    CAST(s.event_timestamp   AS TIMESTAMPTZ),
    CAST(s.kafka_ingested_at AS TIMESTAMPTZ),
    CAST(s.event_date        AS DATE)
FROM (
    SELECT *
    FROM read_parquet('s3://{silver_bucket}/payments/event_date=*/*.parquet', hive_partitioning = true)
    QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY kafka_ingested_at) = 1
) AS s
WHERE NOT EXISTS (
    SELECT 1 FROM pg.silver.payments AS p WHERE p.event_id = s.event_id
)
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


def _libpq_quote(value: str) -> str:
    """Quote a value for a libpq 'key=value' connection string (handles spaces and quotes)."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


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
    """Incrementally load new Silver Parquet rows into silver.payments (idempotent on event_id)."""
    pg = _pg_settings()
    s3 = _s3_settings()
    silver_bucket = _require("SILVER_BUCKET")

    # Explicit DDL (with a primary key) instead of CREATE TABLE AS, so reruns never duplicate rows.
    with psycopg2.connect(**pg) as conn, conn.cursor() as cur:
        cur.execute(CREATE_SILVER_TABLE)

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute("SET TimeZone = 'UTC';")
    con.execute(f"""
        SET s3_endpoint='{_sql_quote(s3['host'])}';
        SET s3_access_key_id='{_sql_quote(s3['access_key'])}';
        SET s3_secret_access_key='{_sql_quote(s3['secret_key'])}';
        SET s3_region='us-east-1';
        SET s3_use_ssl={str(s3['use_ssl']).lower()};
        SET s3_url_style='path';
    """)

    pg_conn_string = " ".join(f"{key}={_libpq_quote(value)}" for key, value in pg.items())
    con.execute(f"ATTACH '{_sql_quote(pg_conn_string)}' AS pg (TYPE POSTGRES);")

    try:
        inserted = con.execute(INCREMENTAL_INSERT.format(silver_bucket=silver_bucket)).fetchone()[0]
    except duckdb.IOException as exc:
        if "No files found" in str(exc):
            raise AirflowSkipException(
                "No Silver Parquet files yet - start the producer and Spark job first."
            ) from exc
        raise

    log.info("Inserted %s new rows into silver.payments", inserted)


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