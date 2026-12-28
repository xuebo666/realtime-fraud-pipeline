"""Every 10 minutes: is the streaming job still writing? Fails (red in the UI) when it isn't.

Airflow doesn't run the stream; it only watches it. The check reads Delta directly (scripts/stream_health.py):
Silver not written for 15 min = unhealthy, and it says whether events stopped arriving (Bronze stale too)
or the Silver query is stuck (Bronze fresh, Silver stale). No retries: a retry would only delay the alert.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from include.pipeline import DEFAULT_ARGS, PROJECT, PY


@dag(
    schedule="*/10 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 0},
    tags=["monitoring"],
    doc_md=__doc__,
)
def stream_health_check():
    BashOperator(
        task_id="check_stream",
        bash_command=f"{PY} {PROJECT}/scripts/stream_health.py --max-age-min 15",
    )


stream_health_check()
