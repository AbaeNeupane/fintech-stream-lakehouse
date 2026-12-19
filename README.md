# PulseFlow: Fault-Tolerant Streaming & Lakehouse Pipeline

A local, fully containerised data platform for **fintech payment telemetry**. It ingests a synthetic event stream (including duplicates, late arrivals and corrupt payloads), lands it in a medallion lakehouse, and serves dbt-modelled Gold marts from PostgreSQL. No paid services or cloud accounts required.

```mermaid
flowchart LR
    P[Producer<br/>faults injected] -->|payment-events| K[(Kafka KRaft)]
    K --> S[Spark Structured Streaming]
    S -->|raw JSON| B[(RustFS: Bronze)]
    S -->|validated + deduplicated Parquet| SV[(RustFS: Silver)]
    S -->|contract violations| D[[dlq-events topic]]
    SV -->|Airflow + DuckDB, incremental| PG[(Postgres silver.payments)]
    PG -->|dbt build + tests| G[(Postgres gold.*)]
```

## Fault tolerance features

| Failure mode | How it is handled |
|---|---|
| Corrupt JSON / contract violations | Validated in Spark (NULL-safe), routed to the `dlq-events` Kafka topic with an `error_reason` |
| Duplicate events | `dropDuplicatesWithinWatermark(event_id)` in Silver; primary key + anti-join in Postgres |
| Late events (up to 15 min) | 20-minute watermark (set `WATERMARK_DELAY=10 minutes` to follow the original plan; events later than 10 min are then dropped); state expires, so it does not grow forever |
| Spark crash / restart | Checkpoints in RustFS; `restart: on-failure`; resumes from last committed Kafka offsets |
| Re-running the Airflow DAG | Incremental and idempotent: only unseen `event_id`s are inserted |
| Empty lake on first DAG run | Task is *skipped* with a clear message instead of failing |
| Bad data reaching marts | dbt tests (unique, not_null, accepted_values, grain check, `decline_rate` in [0, 1]) fail the run |

## Prerequisites

- Docker Desktop (WSL2 backend on Windows) with **4 CPUs and at least 6 GB RAM** (Settings > Resources)
- Free ports (defaults, all configurable in `.env`): `9092`, `9000`, `9001`, `5432`, `8081`, `4040` (and `8082` for the optional Kafka UI)
- Internet access on first run (images + Spark packages are downloaded once)

## Run it

```bash
# 0. Create your config (ports + credentials live only in .env)
cp .env.example .env            # cmd: copy .env.example .env

# 1. Start the platform (first run: ~5-10 min to pull images and build Airflow)
docker compose up -d --build

# 2. Check status: init containers should show "Exited (0)", the rest "running"/"healthy"
docker compose ps -a

# 3. Start the event producer (runs in Docker, no local Python needed)
docker compose --profile producer up -d --build producer

# 4. Watch the Spark job (first start downloads packages, ~1-2 min)
docker compose logs -f spark-streaming
```

Optional Windows shortcut: every command above also exists as a `make` target (`make up`, `make producer`, ...). `make` is not installed on Windows by default, so the plain commands are the primary path.

## Verify each layer

**Lakehouse (RustFS)** - http://localhost:9001, login with `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` from your `.env`. Three buckets exist from the start: `bronze`, `silver`, `checkpoints`.
Data lands in `bronze/payments/ingest_date=...` (raw JSON) and `silver/payments/event_date=...` (Parquet) within ~30 seconds.

**Dead-letter queue**
```bash
docker exec lakehouse-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic dlq-events --from-beginning --max-messages 5 --timeout-ms 10000
```

**Gold marts** - trigger the DAG, then query Postgres:
```bash
docker compose exec airflow-scheduler airflow dags trigger lakehouse_gold_pipeline
# or use the UI: http://localhost:8081  (admin / admin)  -> lakehouse_gold_pipeline -> Trigger

docker exec -it lakehouse-postgres psql -U lakehouse -d warehouse \
  -c "select * from gold.fct_hourly_account_spend order by event_hour desc limit 10;"
```

**Exactly-once check** (should return two equal numbers):
```bash
docker exec -it lakehouse-postgres psql -U lakehouse -d warehouse \
  -c "select count(*) as rows, count(distinct event_id) as unique_events from silver.payments;"
```

## Demo the resilience

```bash
# Crash and recover the streaming job: it resumes from its checkpoints, with no gaps or duplicates
docker compose stop spark-streaming
# wait about a minute here; the producer keeps writing to Kafka meanwhile
docker compose start spark-streaming

# Turn up the chaos: set PRODUCER_FAULT_RATE=0.3 in .env, then recreate the producer
docker compose --profile producer up -d --force-recreate producer
```

## URLs and credentials

| Service | URL / port | Login |
|---|---|---|
| RustFS console | http://localhost:9001 | `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` |
| Airflow | http://localhost:8081 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Spark UI | http://localhost:4040 | - |
| Kafka UI (optional: `docker compose --profile tools up -d kafka-ui`) | http://localhost:8082 | - |
| Postgres | localhost:5432, db `warehouse` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| Kafka (from host) | localhost:9092 | - |
| S3 API (from host) | http://localhost:9000 | same as RustFS console |

Ports and credentials are read from `.env` (template: `.env.example`); the URLs above show the default ports. Containers talk to each other on fixed internal ports, so changing a host port never breaks the stack.

## Stop and reset

```bash
docker compose --profile producer --profile tools down        # stop, keep data
docker compose --profile producer --profile tools down -v     # stop and wipe all data
```

## Tests and linting

```bash
python -m venv .venv && .venv\Scripts\activate      # macOS/Linux: source .venv/bin/activate
pip install -r requirements-dev.txt
pytest tests -v        # pydantic contract, fault-injection mix, Spark validation rules
ruff check .           # lint
```

The Spark rule tests need Java 11/17 on your PATH; without it they skip instead of failing.
dbt tests run as part of the Airflow DAG, or manually:
`docker compose exec airflow-scheduler /home/airflow/dbt_venv/bin/dbt test --project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project`.

## Troubleshooting

- **Spark container keeps restarting**: run `docker compose logs spark-streaming`. Usually it cannot download packages (no internet) or RustFS/Kafka was not ready; `docker compose up -d` again.
- **Silver is empty in RustFS**: confirm the producer is running (`docker compose logs producer`) and Spark shows "Streaming queries started".
- **DAG task is skipped**: no Silver files existed yet. Let the stream run for a minute, then trigger again.
- **Port already in use** (commonly 5432 if you run Postgres locally): change the host side of the port mapping in `docker-compose.yml`.
- **Out of memory / containers killed**: raise Docker Desktop memory to 8 GB or lower `PRODUCER_RATE`.
- **Changed `.env` credentials after first run**: Postgres and RustFS only read them on first start; run the `down -v` reset.

## Project layout

```
docker-compose.yml        # full stack (Kafka, RustFS, Spark, Postgres, Airflow, producer)
producer/                 # event generator + pydantic data contract (Dockerised)
spark_jobs/               # stream_processor.py (Bronze / Silver / DLQ) + validation.py (contract rules)
airflow/                  # custom image (duckdb + isolated dbt venv) and the Gold DAG
dbt_project/              # staging view, two mart tables, tests
docker/postgres-init/     # creates the separate Airflow metadata database
tests/                    # pytest: contract, fault-injection rates, Spark validation rules
pyproject.toml            # ruff + pytest config
.github/workflows/ci.yml  # ruff + pytest on every push
```

## Design decisions and known limitations

- **Spark runs in local mode (2 cores)** so the stack fits a 4-core laptop. For a cluster, point `--master` at a standalone/YARN/K8s master.
- **Bronze/Silver are plain JSON/Parquet** (in separate `bronze` / `silver` buckets), not Delta/Iceberg. Compaction, ACID commits and schema evolution are the natural next step.
- **S3A checkpoints** are fine for local RustFS; on real object stores use a committer-safe checkpoint location.
- **The DAG reads Parquet by glob**, not through Spark's `_spark_metadata` log, so in a rare crash mid-batch an orphan file could be read. Table formats (above) remove this.
- **Late events beyond the watermark are dropped** by design; raise `WATERMARK_DELAY` or add a side output to keep them.
- **Why RustFS and not MinIO?** MinIO's official Docker images were withdrawn, so the lakehouse buckets live in RustFS, an S3-compatible store. Spark (`s3a://`) and DuckDB (`s3://`) only need an S3 endpoint, so swapping stores is a config change.
- **RustFS, Kafka UI and the `rc` tool images use `latest`**; pin versions if you need strict reproducibility.

## License see [LICENSE](LICENSE).