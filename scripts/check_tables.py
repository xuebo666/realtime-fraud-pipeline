"""Print row counts and key checks for the Delta tables (Bronze, Silver, DLQ, mule alerts).

    python scripts/check_tables.py
Safe to run while the stream is running: it only reads.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from delta.tables import DeltaTable

from spark_jobs import common


def main() -> None:
    spark = common.get_spark(app="check-tables", kafka=False, master="local[2]")

    def load(path):
        return spark.read.format("delta").load(path) if DeltaTable.isDeltaTable(spark, path) else None

    bronze, silver, dlq, mule = (load(p) for p in (common.BRONZE_PATH, common.SILVER_PATH,
                                                    common.DLQ_PATH, common.MULE_PATH))
    print("\n=== Bronze ===")
    print("rows:", bronze.count() if bronze is not None else "no table yet")

    print("\n=== Silver ===")
    if silver is None:
        print("no table yet")
    else:
        print("rows (unique txn_ref):", silver.count())
        silver.groupBy("status").count().orderBy("status").show()
        silver.selectExpr(
            "sum(cast(is_flagged as int)) as flagged",
            "sum(cast(flag_large_transfer as int)) as large_transfer",
            "sum(cast(flag_account_drained as int)) as account_drained",
            "sum(cast(flag_balance_mismatch as int)) as balance_mismatch",
            "sum(cast(is_fraud as int)) as actual_fraud",
            "sum(cast(is_flagged and is_fraud as int)) as fraud_caught",
        ).show()
        print("Latency, Postgres insert -> Silver MERGE start (seconds; dbt Gold measures to the MERGE commit, ~2 s later):")
        silver.selectExpr(
            "unix_micros(silver_written_at) - unix_micros(created_at) as us"
        ).selectExpr(
            "round(percentile(us, 0.5) / 1e6, 2) as median_s",
            "round(percentile(us, 0.95) / 1e6, 2) as p95_s",
            "round(max(us) / 1e6, 2) as max_s",
        ).show()

    print("=== DLQ ===")
    if dlq is None:
        print("no table yet")
    else:
        print("rows:", dlq.count())
        dlq.groupBy("error_reason").count().show(truncate=False)

    print("=== Mule alerts ===")
    if mule is None:
        print("no table yet")
    else:
        print("rows:", mule.count())
        mule.orderBy("window_start").show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
