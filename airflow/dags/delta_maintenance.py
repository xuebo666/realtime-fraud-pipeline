"""Hourly OPTIMIZE (compact small files) + VACUUM (delete files no version needs) on the Delta tables.

Silver is rewritten by MERGE every micro-batch, so copy-on-write leaves old files behind: one simulated day
grew Silver to 5.7 GB on disk for 44.5 MB of live data. Compacting + vacuuming brought a test copy to 79 MB.
Hourly with a 1-hour retention keeps that garbage to about one hour's worth while the stream runs.
Safety rules live in scripts/maintain_delta.py: Bronze (a streaming source) always keeps 7 days, other tables
keep >= 1 hour while being written, and Silver is only compacted when the stream is idle.

Trigger manually with params to reclaim everything after a run (stream stopped):
  {"optimize": true, "retention_hours": 0}
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag

from include.pipeline import DEFAULT_ARGS, PROJECT, PY


@dag(
    schedule="@hourly",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["maintenance", "delta"],
    params={
        "optimize": Param(True, type="boolean", description="compact small files first"),
        "retention_hours": Param(1, type="integer", minimum=0,
                                 description="VACUUM retention; raised per table to its safe minimum"),
    },
    doc_md=__doc__,
)
def delta_maintenance():
    BashOperator(
        task_id="optimize_and_vacuum",
        bash_command=(
            f"{PY} {PROJECT}/scripts/maintain_delta.py"
            " {{ '--optimize' if params.optimize else '' }}"
            " --retention-hours {{ params.retention_hours }}"
        ),
    )


delta_maintenance()
