"""Recompute the rule flags on the existing Silver table with the current rules (spark_jobs.transforms).

    python scripts/backfill_silver_flags.py

Use after changing a rule, so stored rows match what the stream now writes. Stop the stream first: this
rewrites Silver, and a concurrent MERGE would conflict. Only rows whose flags change are rewritten.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark_jobs import common
from spark_jobs.transforms import add_rule_flags

FLAGS = ["flag_large_transfer", "flag_account_drained", "flag_balance_mismatch", "is_flagged"]


def main() -> None:
    spark = common.get_spark(app="backfill-flags", kafka=False)
    silver = spark.read.format("delta").load(common.SILVER_PATH)
    fresh = add_rule_flags(silver.drop(*FLAGS)).select("txn_ref", *[F.col(c).alias(f"new_{c}") for c in FLAGS])
    changed = (silver.join(fresh, "txn_ref")
               .filter(" OR ".join(f"{c} <> new_{c}" for c in FLAGS))
               .select("txn_ref", *[f"new_{c}" for c in FLAGS]))
    n = changed.count()
    print("before:", silver.agg(*[F.sum(F.col(c).cast("int")).alias(c) for c in FLAGS]).collect()[0].asDict())
    print("rows whose flags change:", n)
    if n:
        (DeltaTable.forPath(spark, common.SILVER_PATH).alias("t")
            .merge(changed.alias("s"), "t.txn_ref = s.txn_ref")
            .whenMatchedUpdate(set={c: f"s.new_{c}" for c in FLAGS})
            .execute())
    after = spark.read.format("delta").load(common.SILVER_PATH)
    print("after: ", after.agg(*[F.sum(F.col(c).cast("int")).alias(c) for c in FLAGS]).collect()[0].asDict())
    print("rows:", after.count())


if __name__ == "__main__":
    main()
