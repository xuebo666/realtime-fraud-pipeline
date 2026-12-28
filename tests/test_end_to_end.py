"""End to end on a tiny sample: Bronze events -> Spark (Silver, DLQ, mule alerts) -> dbt build -> Gold Parquet.

The unit tests check each part alone; this one checks that the parts fit together, e.g. that a column renamed in
Spark still exists where dbt reads it. Everything is written to a temp folder, never to data/.
"""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from conftest import event
from pyspark.sql import functions as F

from spark_jobs.run_stream import start_mule, start_silver

DBT_PROJECT = Path(__file__).resolve().parent.parent / "dbt_project"


def live(raw: str) -> str:
    """Stamp the event as inserted in Postgres just now, so the measured latency is realistic."""
    e = json.loads(raw)
    e["after"]["created_at"] = datetime.now(UTC).isoformat()
    return json.dumps(e)


def sample_events() -> tuple[list[str], list[str]]:
    """12 transactions as 16 messages: 14 inserts (2 are client retries), 1 status update, 1 broken message."""
    def at(hour, minute):
        return f"2026-01-01T{hour:02d}:{minute:02d}:00Z"

    first = [
        # fraud that both rules catch, fraud that both miss, and a large but legitimate transfer (false alarm)
        event("FRAUD_CAUGHT", 1, amount="2000000.00", old_balance_orig="2000000.00", new_balance_orig="0.00",
              is_fraud=True, event_time=at(10, 0)),
        event("FRAUD_MISSED", 2, type_="CASH_OUT", is_fraud=True, event_time=at(10, 1)),
        event("LARGE_LEGIT", 3, amount="1500000.00", old_balance_orig="5000000.00", new_balance_orig="3500000.00",
              event_time=at(10, 2)),
        # inserted as PENDING, completed later
        event("UPDATED", 4, type_="CASH_OUT", status="PENDING", event_time=at(10, 3)),
        # the other types, one of them sent twice; the CASH_IN balance goes up, which is correct
        event("PAYMENT", 5, type_="PAYMENT", name_dest="M1", event_time=at(10, 4)),
        event("PAYMENT", 6, type_="PAYMENT", name_dest="M1", event_time=at(10, 4)),
        event("CASH_IN", 7, type_="CASH_IN", new_balance_orig="600.00", event_time=at(10, 5)),
        event("DEBIT", 8, type_="DEBIT", event_time=at(10, 6)),
        # 4 transfers to one account within an hour = a mule alert; the retry must not count as a fifth
        *[event(f"MULE_{i}", 8 + i, name_dest="C_MULE", event_time=at(10, 10 * i)) for i in (1, 2, 3, 4)],
        event("MULE_4", 13, name_dest="C_MULE", event_time=at(10, 40)),
    ]
    # a later commit: the update, and an event past 11:10 that lets the 10:00 mule window close
    second = [
        event("UPDATED", 14, op="u", type_="CASH_OUT", status="COMPLETED", event_time=at(10, 3)),
        event("LATER", 15, event_time=at(12, 30)),
    ]
    return [*map(live, first), "this is not json"], [*map(live, second)]


def dbt_build(lake: Path, out: Path) -> None:
    (out / "gold").mkdir(parents=True)
    env = {**os.environ, "DELTA_ROOT": lake.as_posix(), "GOLD_ROOT": (out / "gold").as_posix(),
           "GOLD_DB": (out / "gold.duckdb").as_posix(), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    code = "import sys; from dbt.cli.main import cli; sys.argv[0] = 'dbt'; cli()"   # the dbt of this Python
    r = subprocess.run([sys.executable, "-c", code, "--no-use-colors", "build",
                        "--target-path", str(out / "target"), "--log-path", str(out / "logs")],
                       cwd=DBT_PROJECT, env=env, capture_output=True, text=True, timeout=300, check=False)
    assert r.returncode == 0, f"dbt build failed:\n{r.stdout}\n{r.stderr}"


def test_events_to_gold(spark, bronze_df, tmp_path):
    lake, out = tmp_path / "delta", tmp_path / "out"
    paths = {t: str(lake / t) for t in ("bronze", "silver", "dlq", "alerts_mule")}
    offset = 0
    for commit in sample_events():
        (bronze_df(commit).withColumn("offset", F.col("offset") + offset)      # Kafka offsets keep counting
            .write.format("delta").mode("append").save(paths["bronze"]))
        offset += len(commit)

    start_silver(spark, True, paths["bronze"], paths["silver"], paths["dlq"],
                 str(tmp_path / "ckpt_silver")).awaitTermination()
    start_mule(spark, True, paths["bronze"], paths["alerts_mule"], str(tmp_path / "ckpt_mule"),
               max_files_per_trigger=1).awaitTermination()
    dbt_build(lake, out)

    con = duckdb.connect()

    def gold(sql: str, table: str) -> list[tuple]:
        return con.execute(f"SELECT {sql} FROM '{(out / 'gold' / table).as_posix()}.parquet'").fetchall()

    summary = gold("cdc_events, insert_events, update_events, duplicate_inserts_removed, silver_txns, "
                   "txns_pending, dlq_rows, mule_alerts", "agg_pipeline_summary")
    assert summary == [(16, 14, 1, 2, 12, 0, 1, 1)]

    rules = {r[0]: r[1:] for r in gold("rule_key, flagged_count, true_positives, false_negatives",
                                       "agg_rule_performance")}
    assert rules == {
        "any_rule": (2, 1, 1),
        "large_transfer": (2, 1, 1),
        "account_drained": (1, 1, 1),
        "mule_dest": (4, 0, 2),
        "balance_mismatch": (0, 0, 2),
    }

    # latency is measured to the MERGE commit found in Spark's own Delta log, for every row never updated
    measured, slowest, no_commit = gold("count(insert_latency_s), max(insert_latency_s), "
                                        "count(*) FILTER (WHERE silver_committed_at IS NULL)", "fct_transactions")[0]
    assert (measured, no_commit) == (11, 0) and 0 < slowest < 300
