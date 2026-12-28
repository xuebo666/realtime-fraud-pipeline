"""DAG checks, run inside the Airflow image:  cd airflow && astro dev pytest

They load the DAGs folder the way the scheduler does, so a broken import or a mis-wired DAG fails here
instead of silently disappearing from the UI.
"""

import pytest
from airflow.models import DagBag

EXPECTED = {"dbt_build", "daily_fraud_report", "stream_health_check", "delta_maintenance"}


@pytest.fixture(scope="session")
def dagbag():
    return DagBag(include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_exist(dagbag):
    assert set(dagbag.dag_ids) == EXPECTED


def test_no_catchup_and_tagged(dagbag):
    for dag_id in EXPECTED:
        dag = dagbag.dags[dag_id]
        assert dag.catchup is False, dag_id     # never backfill months of missed 10-min slots
        assert dag.tags, dag_id


def test_writers_never_overlap(dagbag):
    # two runs writing gold.duckdb / the Delta tables at once would collide
    for dag_id in ("dbt_build", "delta_maintenance"):
        assert dagbag.dags[dag_id].max_active_runs == 1


def test_report_runs_on_gold_asset(dagbag):
    dbt = dagbag.dags["dbt_build"]
    outlets = {a.name for a in dbt.get_task("dbt_build").outlets}
    assert outlets == {"gold_layer"}
    report = dagbag.dags["daily_fraud_report"]
    assert "gold_layer" in str(report.timetable.asset_condition)


def test_health_check_alerts_without_retry(dagbag):
    assert dagbag.dags["stream_health_check"].get_task("check_stream").retries == 0
