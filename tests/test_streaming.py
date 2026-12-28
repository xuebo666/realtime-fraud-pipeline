"""End-to-end tests of the streaming queries, reading a Bronze Delta table in a temp folder (no Kafka).

They use trigger(availableNow=True): process everything available, then stop.
"""

from conftest import event

from spark_jobs.run_stream import start_mule, start_silver


def _write_bronze(bronze_df, path, values):
    bronze_df(values).write.format("delta").mode("append").save(path)


def test_silver_merge_dedups_updates_and_dlq(spark, bronze_df, tmp_path):
    bronze, silver, dlq, ckpt = (str(tmp_path / n) for n in ("bronze", "silver", "dlq", "ckpt"))

    # Batch 1: a pending transfer, its client retry, another txn, and one broken message.
    _write_bronze(bronze_df, bronze, [
        event("T1", 10, status="PENDING", txn_id=1),
        event("T1", 12, status="PENDING", txn_id=2),
        event("T2", 11, txn_id=3),
        "not json",
    ])
    start_silver(spark, True, bronze, silver, dlq, ckpt).awaitTermination()
    rows = {r.txn_ref: r.status for r in spark.read.format("delta").load(silver).collect()}
    assert rows == {"T1": "PENDING", "T2": "COMPLETED"}
    assert spark.read.format("delta").load(dlq).count() == 1

    # Batch 2, a later micro-batch: the status update arrives.
    _write_bronze(bronze_df, bronze, [event("T1", 20, op="u", status="COMPLETED", txn_id=1)])
    start_silver(spark, True, bronze, silver, dlq, ckpt).awaitTermination()
    rows = {r.txn_ref: r.status for r in spark.read.format("delta").load(silver).collect()}
    assert rows == {"T1": "COMPLETED", "T2": "COMPLETED"}

    # Batch 3: an OLD version arriving late (lsn 12 < 20) must not overwrite the newer one.
    _write_bronze(bronze_df, bronze, [event("T1", 12, status="PENDING", txn_id=2)])
    start_silver(spark, True, bronze, silver, dlq, ckpt).awaitTermination()
    assert spark.read.format("delta").load(silver).where("txn_ref = 'T1'").first().status == "COMPLETED"

    # Restart with the same checkpoint and no new data: nothing changes (no double counting).
    start_silver(spark, True, bronze, silver, dlq, ckpt).awaitTermination()
    assert spark.read.format("delta").load(silver).count() == 2
    assert spark.read.format("delta").load(dlq).count() == 1


def test_mule_window_counts_unique_transfers_after_watermark(spark, bronze_df, tmp_path):
    bronze, out, ckpt = (str(tmp_path / n) for n in ("bronze", "mule", "ckpt"))

    def transfer(ref, lsn, minute, dest="C_MULE", hour=10):
        return event(ref, lsn, type_="TRANSFER", name_dest=dest, event_time=f"2026-01-01T{hour:02d}:{minute:02d}:00Z")

    # Commit 1: 5 transfers to one account in the 10:00 hour, a retry of one of them, 1 to another account.
    _write_bronze(bronze_df, bronze, [
        transfer("T1", 1, 5), transfer("T2", 2, 15), transfer("T3", 3, 25), transfer("T4", 4, 35),
        transfer("T5", 5, 45), transfer("T5", 6, 45),           # retry: must not count twice
        transfer("T6", 7, 50, dest="C_OTHER"),
    ])
    # Commit 2: a later event moves the watermark past 11:00 + 10 min, so the 10:00 window can close.
    _write_bronze(bronze_df, bronze, [transfer("T7", 8, 30, dest="C_OTHER", hour=12)])

    start_mule(spark, True, bronze, out, ckpt, min_transfers=4, max_files_per_trigger=1).awaitTermination()
    alerts = spark.read.format("delta").load(out).collect()
    assert [(a.name_dest, a.transfer_count) for a in alerts] == [("C_MULE", 5)]
    assert str(alerts[0].window_start) == "2026-01-01 10:00:00"
