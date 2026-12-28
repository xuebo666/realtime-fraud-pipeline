"""Shared settings for the pipeline DAGs.

The repo is mounted into the Airflow containers at /usr/local/airflow/project (docker-compose.override.yml),
and dbt + DuckDB + delta-rs live in their own virtualenv (Dockerfile), separate from Airflow's packages.
"""

import os
from datetime import timedelta

from airflow.sdk import Asset

PROJECT = os.environ.get("PIPELINE_PROJECT_DIR", "/usr/local/airflow/project")
VENV_BIN = os.environ.get("PIPELINE_VENV_BIN", "/usr/local/airflow/pipeline_venv/bin")
PY = f"{VENV_BIN}/python"
DBT = f"{VENV_BIN}/dbt"

# Emitted by dbt_build when Gold is rebuilt; daily_fraud_report is scheduled on it (data-aware scheduling).
GOLD = Asset(name="gold_layer", uri=f"file://{PROJECT}/data/sample_gold")

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}
