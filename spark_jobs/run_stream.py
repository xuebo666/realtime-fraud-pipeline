r"""Start the streaming pipeline: Kafka -> Bronze, Bronze -> Silver + DLQ, Bronze -> mule alerts.

    python -m spark_jobs.run_stream                 # runs until Ctrl+C, a micro-batch every 10 seconds
    python -m spark_jobs.run_stream --available-now # process everything available, then stop (for Airflow later)
    python -m spark_jobs.run_stream --queries bronze silver   # run only some queries (e.g. one per process)

Three independent queries, each with its own checkpoint. If one fails, only that one is restarted (from its
checkpoint, up to MAX_RESTARTS times with a growing wait) while the others keep running. If it keeps
failing, everything stops and the process exits with an error, so a supervisor or the Airflow health check
notices. For full isolation run each query as its own process with --queries.

    Redpanda topic --[bronze]--> Bronze (Delta, raw)
                                   |--[silver]--> parse --> good: MERGE into Silver on txn_ref (+ rule flags)
                                   |                   \--> bad:  append to DLQ
                                   \--[mule]----> parse --> 1-hour window per receiving account --> alerts_mule
"""

from __future__ import annotations

import argparse
import signal
import threading
import time
from collections.abc import Callable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from spark_jobs import common
from spark_jobs.schemas import BRONZE_SCHEMA
from spark_jobs.transforms import (
    add_rule_flags,
    latest_per_txn,
    mule_alerts,
    parse_events,
)


def _trigger(available_now: bool) -> dict:
    return {"availableNow": True} if available_now else {"processingTime": common.TRIGGER_INTERVAL}


def ensure_bronze(spark: SparkSession, path: str = common.BRONZE_PATH) -> None:
    """Create an empty Bronze table if there is none, so the downstream queries can start reading it."""
    spark.createDataFrame([], BRONZE_SCHEMA).write.format("delta").mode("ignore").save(path)


# --- Query 1: Kafka -> Bronze ---------------------------------------------------------------------
def start_bronze(spark: SparkSession, available_now: bool = False) -> StreamingQuery:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", common.KAFKA_BOOTSTRAP)
        .option("subscribe", common.TOPIC)
        .option("startingOffsets", "earliest")          # only used on the very first run; then the checkpoint wins
        .option("maxOffsetsPerTrigger", common.MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    # No parsing here: Bronze must accept anything, so no message is ever lost, even a broken one.
    bronze = raw.select(
        F.col("key").cast("string"),
        F.col("value").cast("string"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingest_time"),
    )
    return (
        bronze.writeStream.queryName("bronze")
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", common.CKPT_BRONZE)
        .trigger(**_trigger(available_now))
        .start(common.BRONZE_PATH)
    )


# --- Query 2: Bronze -> Silver + DLQ --------------------------------------------------------------
def make_silver_writer(silver_path: str, dlq_path: str):
    """Return the foreachBatch function. Each call gets one micro-batch as a normal (batch) DataFrame."""

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        good, bad = parse_events(batch)
        good = good.persist()                 # used twice below; don't re-parse

        try:
            # DLQ: append, made idempotent with Delta's txnAppId/txnVersion. If this batch is retried after a
            # crash, Delta sees the same (appId, version) and skips the write instead of duplicating rows.
            # The DLQ table remembers the highest version: delete data/checkpoints only together with data/delta,
            # or a fresh checkpoint's batch ids (0, 1, ...) would be skipped as "already written".
            (bad.write.format("delta").mode("append")
                .option("txnAppId", "silver_dlq").option("txnVersion", batch_id)
                .save(dlq_path))

            latest = add_rule_flags(latest_per_txn(good)).withColumn("silver_written_at", F.current_timestamp())

            if not DeltaTable.isDeltaTable(spark, silver_path):
                latest.limit(0).write.format("delta").save(silver_path)   # create the table with the right schema

            # MERGE on the business key. Newer lsn wins, so:
            #   duplicate insert (retry)  -> same txn_ref, ends as one row
            #   status update (op u)      -> replaces the older PENDING version
            #   batch replayed after crash-> same result again (idempotent)
            (DeltaTable.forPath(spark, silver_path).alias("t")
                .merge(latest.alias("s"), "t.txn_ref = s.txn_ref")
                .whenMatchedUpdateAll(condition="s.lsn > t.lsn")
                .whenNotMatchedInsertAll()
                .execute())
        finally:
            good.unpersist()          # also after a failure: the query restarts in this same session

    return write_batch


def start_silver(spark: SparkSession, available_now: bool = False,
                 bronze_path: str = common.BRONZE_PATH, silver_path: str = common.SILVER_PATH,
                 dlq_path: str = common.DLQ_PATH, checkpoint: str = common.CKPT_SILVER) -> StreamingQuery:
    return (
        spark.readStream.format("delta").load(bronze_path)
        .writeStream.queryName("silver")
        .foreachBatch(make_silver_writer(silver_path, dlq_path))
        .option("checkpointLocation", checkpoint)
        .trigger(**_trigger(available_now))
        .start()
    )


# --- Query 3: Bronze -> mule alerts ---------------------------------------------------------------
def start_mule(spark: SparkSession, available_now: bool = False,
               bronze_path: str = common.BRONZE_PATH, out_path: str = common.MULE_PATH,
               checkpoint: str = common.CKPT_MULE, min_transfers: int = common.MULE_MIN_TRANSFERS,
               max_files_per_trigger: int | None = None) -> StreamingQuery:
    # Reads Bronze, not Silver: Silver is changed by MERGE, and a Delta stream can't follow updated rows.
    reader = spark.readStream.format("delta")
    if max_files_per_trigger:
        reader = reader.option("maxFilesPerTrigger", max_files_per_trigger)
    good, _ = parse_events(reader.load(bronze_path))      # bad rows are already handled by the silver query
    return (
        mule_alerts(good, min_transfers=min_transfers)
        .writeStream.queryName("mule")
        .format("delta")
        .outputMode("append")                               # a window is written once, after the watermark passes
        .option("checkpointLocation", checkpoint)
        .trigger(**_trigger(available_now))
        .start(out_path)
    )


STARTERS: dict[str, Callable[..., StreamingQuery]] = {
    "bronze": start_bronze, "silver": start_silver, "mule": start_mule,
}
MAX_RESTARTS = 3
RESTART_BACKOFF_S = 10
HEALTHY_RESET_S = 600              # ran 10 min without failing: reset its restart count


def supervise(starters: dict[str, Callable[[], StreamingQuery]], stop: threading.Event, *,
              max_restarts: int = MAX_RESTARTS, backoff_s: float = RESTART_BACKOFF_S,
              poll_s: float = 2, healthy_s: float = HEALTHY_RESET_S) -> tuple[str, Exception | None] | None:
    """Run the queries until `stop` is set. Restart a failed query on its own; the others keep running.

    max_restarts counts failures in a row: a query that ran for healthy_s seconds before failing starts again
    from 0, so a few unrelated failures spread over days (e.g. a MERGE conflict with maintenance) never add up.
    Returns None after a requested stop, or (name, error) for a query that failed more than max_restarts times.
    All queries are stopped before returning.
    """
    queries = {name: start() for name, start in starters.items()}
    restarts = dict.fromkeys(queries, 0)
    started_at = dict.fromkeys(queries, time.monotonic())
    gave_up = None
    while not stop.is_set() and gave_up is None:
        for name, q in queries.items():
            if q.isActive:
                continue
            error = q.exception()
            if time.monotonic() - started_at[name] >= healthy_s:
                restarts[name] = 0             # it had been running fine: this is a new failure, not a loop
            restarts[name] += 1
            if restarts[name] > max_restarts:
                gave_up = (name, error)
                break
            wait = backoff_s * restarts[name]
            print(f"Query '{name}' stopped ({error}). Restart {restarts[name]}/{max_restarts} in {wait:g} s; "
                  f"the other queries keep running.")
            if stop.wait(wait):
                break
            queries[name] = starters[name]()
            started_at[name] = time.monotonic()
        stop.wait(poll_s)
    for q in queries.values():
        if q.isActive:
            q.stop()                    # graceful: finishes or abandons the batch cleanly; checkpoint stays valid
    return gave_up


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--available-now", action="store_true", help="process what is available, then stop")
    p.add_argument("--queries", nargs="+", choices=list(STARTERS), default=list(STARTERS),
                   help="which queries to run (default: all three)")
    args = p.parse_args()
    names = [n for n in STARTERS if n in args.queries]          # keep bronze -> silver -> mule order

    spark = common.get_spark()
    ensure_bronze(spark)
    print(f"Delta tables under {common.DATA / 'delta'}")

    if args.available_now:
        # One pass, in order: Bronze must finish first so Silver and mule see everything it wrote.
        for name in names:
            STARTERS[name](spark, True).awaitTermination()
        print("Done: all available data processed.")
        spark.stop()
        return

    # Our own Ctrl+C / kill handler, installed after Spark's: it only sets a flag. Waiting happens in Python
    # (not in a blocking Java call), so the handler never collides with a call to Spark in progress.
    stop_requested = threading.Event()

    def request_stop(signum, _frame):
        print(f"\n{signal.Signals(signum).name} received: stopping after the current micro-batch...")
        stop_requested.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    print(f"Running: {', '.join(names)}. Ctrl+C to stop.")
    gave_up = supervise({n: (lambda n=n: STARTERS[n](spark)) for n in names}, stop_requested)
    spark.stop()
    if gave_up:
        name, error = gave_up
        raise SystemExit(f"Query '{name}' failed {MAX_RESTARTS + 1} times, stopping: {error}")
    print("Stopped cleanly.")


if __name__ == "__main__":
    main()
