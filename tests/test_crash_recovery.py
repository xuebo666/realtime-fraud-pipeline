"""A Silver micro-batch that dies halfway is retried from the checkpoint without losing or doubling anything.

Each batch makes two separate writes (append to the DLQ, then MERGE into Silver), and Spark records it as done
only after both. So there are two bad moments to die, and each relies on a different safeguard:
  1. between the writes: the retry appends to the DLQ again -> skipped, thanks to Delta's txnAppId/txnVersion
  2. after both writes, before Spark records the batch: the retry MERGEs again -> no change (key + lsn)
The crash is an exception raised at that exact point, so the test is repeatable.
"""

import pytest
from conftest import event
from pyspark.errors import StreamingQueryException

from spark_jobs import run_stream

EVENTS = [
    event("T1", 10, status="PENDING"),
    event("T1", 12, status="PENDING"),                  # client retry
    event("T2", 11),
    event("T1", 20, op="u", status="COMPLETED"),
    "not json",
]


def crash_once(func, *, before: bool):
    """Wrap func so its first call raises, either instead of running or right after it finished."""
    calls = []

    def wrapper(*args, **kwargs):
        calls.append(1)
        if before and len(calls) == 1:
            raise RuntimeError("simulated crash")
        result = func(*args, **kwargs)
        if len(calls) == 1:
            raise RuntimeError("simulated crash")
        return result

    wrapper.calls = calls
    return wrapper


@pytest.fixture
def lake(spark, bronze_df, tmp_path):
    paths = [str(tmp_path / n) for n in ("bronze", "silver", "dlq", "ckpt")]
    bronze_df(EVENTS).write.format("delta").save(paths[0])

    def run():
        run_stream.start_silver(spark, True, *paths).awaitTermination()

    def state():
        silver = sorted((r.txn_ref, r.status, r.lsn) for r in spark.read.format("delta").load(paths[1]).collect())
        return silver, spark.read.format("delta").load(paths[2]).count()

    return run, state


EXPECTED = ([("T1", "COMPLETED", 20), ("T2", "COMPLETED", 11)], 1)     # Silver rows, DLQ row count


def test_crash_between_dlq_and_silver(lake, spark, monkeypatch, tmp_path):
    run, state = lake
    flags = crash_once(run_stream.add_rule_flags, before=True)          # called after the DLQ write, before MERGE
    monkeypatch.setattr(run_stream, "add_rule_flags", flags)

    with pytest.raises(StreamingQueryException, match="simulated crash"):
        run()
    assert spark.read.format("delta").load(str(tmp_path / "dlq")).count() == 1     # first write done...
    assert not (tmp_path / "silver").exists()                                      # ...second one not

    run()
    assert len(flags.calls) == 2                                        # the same batch really ran again
    assert state() == EXPECTED


def test_crash_after_both_writes(lake, monkeypatch):
    run, state = lake
    wrapped = []

    def make_writer(*args, real=run_stream.make_silver_writer):
        wrapped[:] = wrapped or [crash_once(real(*args), before=False)]
        return wrapped[0]

    monkeypatch.setattr(run_stream, "make_silver_writer", make_writer)

    with pytest.raises(StreamingQueryException, match="simulated crash"):
        run()
    assert state() == EXPECTED                                          # everything written, batch not recorded

    run()
    assert len(wrapped[0].calls) == 2
    assert state() == EXPECTED
