"""Pure DataFrame transformations (no reading or writing), so they can be unit-tested without Kafka.

Each function works on both batch and streaming DataFrames unless its docstring says otherwise.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from spark_jobs.common import (
    LARGE_TRANSFER_THRESHOLD,
    MULE_MIN_TRANSFERS,
    MULE_WINDOW,
    RISKY_TYPES,
    WATERMARK_DELAY,
)
from spark_jobs.schemas import ENVELOPE_SCHEMA

MONEY = "decimal(18,2)"
MONEY_COLUMNS = ["amount", "old_balance_orig", "new_balance_orig", "old_balance_dest", "new_balance_dest"]

SILVER_COLUMNS = [
    "txn_id", "txn_ref", "step", "event_time", "type", "amount",
    "name_orig", "old_balance_orig", "new_balance_orig",
    "name_dest", "old_balance_dest", "new_balance_dest",
    "is_fraud", "is_flagged_fraud", "status", "created_at", "updated_at",
    "op", "lsn", "cdc_ts", "kafka_offset", "ingest_time",
]


def _error_reason() -> Column:
    """First problem found in a parsed row, or null if the row is good."""
    return (
        F.when(F.col("value").isNull(), F.lit("empty message"))
        .when(F.col("e.after").isNull(), F.lit("not a CDC event (invalid JSON or no 'after')"))
        .when(F.col("op").isNull() | ~F.col("op").isin("c", "u", "r"), F.lit("missing or unexpected op"))
        .when(F.col("txn_ref").isNull(), F.lit("missing txn_ref"))
        .when(F.col("event_time").isNull(), F.lit("bad or missing event_time"))
        .when(F.col("amount").isNull(), F.lit("bad or missing amount"))
        .when(F.col("type").isNull(), F.lit("missing type"))
        .when(F.col("lsn").isNull(), F.lit("missing source.lsn"))
    )


def parse_events(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Bronze rows -> (good, bad).

    good: one typed row per change event, columns SILVER_COLUMNS.
    bad:  value, error_reason, kafka_offset, ingest_time (for the DLQ).
    """
    parsed = bronze.withColumn("e", F.from_json("value", ENVELOPE_SCHEMA))
    typed = parsed.select(
        "value",
        "e",
        F.col("offset").alias("kafka_offset"),
        "ingest_time",
        F.col("e.op").alias("op"),
        F.col("e.source.lsn").alias("lsn"),
        F.expr("timestamp_millis(e.ts_ms)").alias("cdc_ts"),
        *[F.col(f"e.after.{c}").alias(c) for c in (
            "txn_id", "txn_ref", "step", "type", "name_orig", "name_dest",
            "is_fraud", "is_flagged_fraud", "status",
        )],
        *[F.col(f"e.after.{c}").cast(MONEY).alias(c) for c in MONEY_COLUMNS],
        *[F.col(f"e.after.{c}").cast("timestamp").alias(c) for c in ("event_time", "created_at", "updated_at")],
    ).withColumn("error_reason", _error_reason())

    good = typed.where(F.col("error_reason").isNull()).select(*SILVER_COLUMNS)
    bad = typed.where(F.col("error_reason").isNotNull()).select("value", "error_reason", "kafka_offset", "ingest_time")
    return good, bad


def latest_per_txn(events: DataFrame) -> DataFrame:
    """Keep one row per txn_ref: the newest version by Postgres log position (lsn). Batch DataFrames only.

    Arrival order can't be trusted (retries, late events, reprocessing); lsn is the database's own order.
    """
    newest_first = Window.partitionBy("txn_ref").orderBy(F.col("lsn").desc())
    return events.withColumn("_rn", F.row_number().over(newest_first)).where("_rn = 1").drop("_rn")


def add_rule_flags(df: DataFrame, large_threshold: float = LARGE_TRANSFER_THRESHOLD) -> DataFrame:
    """Row-level fraud rules. The mule rule needs a time window, so it lives in mule_alerts instead."""
    risky = F.col("type").isin(*RISKY_TYPES)
    customer_to_customer = F.col("name_orig").startswith("C") & F.col("name_dest").startswith("C")
    deposit = F.col("type") == "CASH_IN"
    return (
        df.withColumn("flag_large_transfer", risky & (F.col("amount") > F.lit(large_threshold)))
        .withColumn(
            "flag_account_drained",
            risky & (F.col("amount") > 0) & (F.col("amount") == F.col("old_balance_orig")),
        )
        # Data-quality signal, not a fraud rule: in PaySim it matches almost no fraud (16 of 113,190 rows).
        # Direction matters: a CASH_IN (deposit) raises the sender's balance, every other type lowers it.
        # (The first version always expected old - amount = new and flagged nearly every correct deposit.)
        .withColumn(
            "flag_balance_mismatch",
            customer_to_customer
            & (deposit | (F.col("old_balance_orig") >= F.col("amount")))
            & (F.abs(F.when(deposit, F.col("old_balance_orig") + F.col("amount"))
                      .otherwise(F.col("old_balance_orig") - F.col("amount"))
                     - F.col("new_balance_orig")) > F.lit(0.01)),
        )
        .withColumn("is_flagged", F.col("flag_large_transfer") | F.col("flag_account_drained"))
    )


def mule_alerts(good: DataFrame, min_transfers: int = MULE_MIN_TRANSFERS,
                window: str = MULE_WINDOW, watermark: str = WATERMARK_DELAY) -> DataFrame:
    """Accounts receiving >= min_transfers TRANSFERs within one event-time window. Streaming DataFrames only.

    - Only inserts (op c): updates change status, not the transfer itself.
    - The watermark says how long to wait for late events; windows are written once it passes their end,
      and events later than that are dropped from the count.
    - Client retries share a txn_ref, so they are removed before counting.
    """
    transfers = (
        good.where((F.col("op") == "c") & (F.col("type") == "TRANSFER"))
        .withWatermark("event_time", watermark)
        .dropDuplicatesWithinWatermark(["txn_ref"])
    )
    return (
        transfers.groupBy(F.window("event_time", window).alias("w"), "name_dest")
        .agg(
            F.count("*").alias("transfer_count"),
            F.sum("amount").alias("total_amount"),
            F.sum(F.col("is_fraud").cast("int")).alias("fraud_count"),
        )
        .where(F.col("transfer_count") >= min_transfers)
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "name_dest", "transfer_count", "total_amount", "fraud_count",
        )
    )
