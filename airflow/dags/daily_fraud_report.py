"""Write a Markdown fraud report per simulated day (data/reports/sim_day_NN.md) whenever Gold is rebuilt.

Scheduled on the Gold asset, not on a clock: with --speed 24 a simulated day passes every real hour,
so a cron schedule would be wrong at any other speed. Data-aware scheduling runs it when new data exists.
Days are grouped by event time; a day not finished yet is labelled "in progress". Rewrites all reports
each run, so re-runs are safe.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from include.pipeline import DEFAULT_ARGS, GOLD, PROJECT, PY


@dag(
    schedule=[GOLD],
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["gold", "report"],
    doc_md=__doc__,
)
def daily_fraud_report():
    BashOperator(
        task_id="write_reports",
        bash_command=f"{PY} {PROJECT}/scripts/fraud_report.py",
    )


daily_fraud_report()
