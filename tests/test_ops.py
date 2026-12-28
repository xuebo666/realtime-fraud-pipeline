"""Tests for the batch-side scripts that Airflow runs: health check, Delta maintenance, dbt results export."""

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

from export_dbt_results import rows
from maintain_delta import maintain
from stream_health import check

T = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def write(spark, path, rows_, schema, mode="append"):
    spark.createDataFrame(rows_, schema).write.format("delta").mode(mode).save(str(path))


def make_lake(spark, root: Path, bronze_at: datetime, silver_at: datetime) -> None:
    write(spark, root / "bronze", [("k", "{}", bronze_at)], "key string, value string, ingest_time timestamp")
    write(spark, root / "silver", [("T1", silver_at)], "txn_ref string, silver_written_at timestamp")
    write(spark, root / "dlq", [], "value string, error_reason string, kafka_offset long, ingest_time timestamp")


def test_health_tells_stuck_silver_from_no_events(spark, tmp_path):
    make_lake(spark, tmp_path, bronze_at=T, silver_at=T - timedelta(minutes=30))

    stuck = check(15, now=T + timedelta(minutes=1), delta_root=tmp_path)
    assert not stuck["healthy"] and "Silver query is stuck" in stuck["problem"]

    stopped = check(15, now=T + timedelta(hours=5), delta_root=tmp_path)
    assert not stopped["healthy"] and "no new events" in stopped["problem"]

    ok = check(60, now=T + timedelta(minutes=1), delta_root=tmp_path)
    assert ok["healthy"] and ok["dlq_rows"] == 0


def test_health_reports_missing_tables(tmp_path):
    result = check(15, now=T, delta_root=tmp_path)
    assert not result["healthy"] and "missing Delta tables" in result["problem"]


def silver_with_garbage(spark, root: Path) -> None:
    schema = "txn_ref string, amount double"
    for i in range(4):                                   # 4 small files
        write(spark, root / "silver", [(f"T{i}", float(i))], schema)
    write(spark, root / "silver", [(f"T{i}", float(i)) for i in range(4)], schema, mode="overwrite")


def test_maintain_compacts_and_vacuums_idle_table(spark, tmp_path):
    silver_with_garbage(spark, tmp_path)
    r = maintain("silver", optimize=True, retention_hours=0, idle_min=0, dry_run=False, delta_root=tmp_path)
    assert r["idle"] and r["files_after"] == 1 and r["vacuum"]["files_deleted"] > 0
    assert spark.read.format("delta").load(str(tmp_path / "silver")).count() == 4


def test_maintain_protects_a_table_being_written(spark, tmp_path):
    silver_with_garbage(spark, tmp_path)
    r = maintain("silver", optimize=True, retention_hours=0, idle_min=10**9, dry_run=False, delta_root=tmp_path)
    assert not r["idle"] and r["optimize"].startswith("skipped")
    assert r["vacuum"]["retention_hours"] == 1 and "being written" in r["retention_raised"]
    assert r["vacuum"]["files_deleted"] == 0          # everything is younger than 1 hour
    assert r["files_after"] == r["files_before"]


def test_bronze_keeps_7_days_even_when_idle(spark, tmp_path):
    # Bronze is a streaming source: a restarting Silver/mule query may need files compaction replaced
    for i in range(3):
        write(spark, tmp_path / "bronze", [("k", "{}", T)], "key string, value string, ingest_time timestamp")
    r = maintain("bronze", optimize=True, retention_hours=0, idle_min=0, dry_run=False, delta_root=tmp_path)
    assert r["optimize"]["files_removed"] == 3
    assert r["vacuum"] == {"retention_hours": 168, "files_deleted": 0}
    assert "streaming source" in r["retention_raised"]


def test_maintain_dry_run_changes_nothing(spark, tmp_path):
    silver_with_garbage(spark, tmp_path)
    r = maintain("silver", optimize=True, retention_hours=0, idle_min=0, dry_run=True, delta_root=tmp_path)
    assert r["files_after"] == r["files_before"] and r["vacuum"]["files_would_delete"] > 0


def test_export_dbt_results_rows():
    run_results = {
        "metadata": {"generated_at": "2026-12-22T07:40:55Z"},
        "results": [
            {"unique_id": "model.fraud_gold.fct_transactions", "status": "success",
             "failures": None, "execution_time": 0.44, "message": "OK"},
            {"unique_id": "test.fraud_gold.unique_fct_transactions_txn_ref.abc123", "status": "fail",
             "failures": 3, "execution_time": 0.02, "message": "Got 3 results"},
        ],
    }
    out = rows(run_results)
    assert out[0][1:4] == ("model", "fct_transactions", "success")
    assert out[1][1:5] == ("test", "unique_fct_transactions_txn_ref", "fail", 3)
