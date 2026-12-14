FROM apache/airflow:2.9.1-python3.11

USER airflow

# duckdb goes into Airflow's own environment (the DAG imports it directly).
# dbt gets an isolated venv so its dependencies can't conflict with Airflow's.
RUN pip install --no-cache-dir duckdb==1.0.0 \
 && python -c "import duckdb; c = duckdb.connect(); c.execute('INSTALL httpfs'); c.execute('INSTALL postgres')" \
 && python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core==1.8.2 dbt-postgres==1.8.2
