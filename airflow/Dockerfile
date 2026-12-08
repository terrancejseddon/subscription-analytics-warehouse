FROM apache/airflow:2.10.5-python3.12

# Isolate dbt Core + DuckDB + project dependencies from Airflow's pinned site-packages
USER airflow

RUN mkdir -p /opt/airflow/project /opt/airflow/warehouse /opt/airflow/exports

WORKDIR /opt/airflow/project

COPY --chown=airflow:root pyproject.toml README.md /opt/airflow/project/
COPY --chown=airflow:root src/ingestion /opt/airflow/project/src/ingestion

RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir /opt/airflow/project
