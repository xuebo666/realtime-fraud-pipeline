"""Rebuild Gold from Silver every 30 minutes and record the dbt results.

source_freshness  warns (doesn't fail) when Silver is older than 30 min: see dbt_project/models/sources.yml.
dbt_build         `dbt build` = run every model, then its tests, in dependency order. Publishes the Gold
                  asset only on success, so a failed build never triggers the report.
                  dbt's results are exported to data/sample_gold/dbt_results.parquet even when the build
                  fails (the Power BI health page should show failures), and the task still fails.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from include.pipeline import DBT, DEFAULT_ARGS, GOLD, PROJECT, PY


@dag(
    schedule="*/30 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,           # don't backfill every missed 30-min slot since start_date
    max_active_runs=1,       # never two builds writing the same DuckDB file / Parquet at once
    default_args=DEFAULT_ARGS,
    tags=["gold", "dbt"],
    doc_md=__doc__,
)
def dbt_build():
    freshness = BashOperator(
        task_id="source_freshness",
        cwd=f"{PROJECT}/dbt_project",
        bash_command=f"{DBT} source freshness",
    )
    build = BashOperator(
        task_id="dbt_build",
        cwd=f"{PROJECT}/dbt_project",
        bash_command=f"{DBT} build; rc=$?; {PY} {PROJECT}/scripts/export_dbt_results.py; exit $rc",
        outlets=[GOLD],
    )
    freshness >> build


dbt_build()
