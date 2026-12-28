"""Shared test setup: one small local Spark session (no Kafka needed) and a fake Debezium event builder."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from spark_jobs.common import get_spark
from spark_jobs.schemas import BRONZE_SCHEMA


@pytest.fixture(scope="session")
def spark():
    s = get_spark(app="tests", kafka=False, master="local[2]")
    yield s
    s.stop()


def event(txn_ref: str, lsn: int, *, op: str = "c", status: str = "COMPLETED", type_: str = "TRANSFER",
          amount: str = "100.00", old_balance_orig: str = "500.00", new_balance_orig: str = "400.00",
          name_orig: str = "C100", name_dest: str = "C200", event_time: str = "2026-01-01T00:00:01.461383Z",
          is_fraud: bool = False, txn_id: int = 1) -> str:
    """A Debezium change event shaped like the real ones from the connector."""
    row = {
        "txn_id": txn_id, "txn_ref": txn_ref, "step": 1, "event_time": event_time, "type": type_,
        "amount": amount, "name_orig": name_orig, "old_balance_orig": old_balance_orig,
        "new_balance_orig": new_balance_orig, "name_dest": name_dest, "old_balance_dest": "0.00",
        "new_balance_dest": "0.00", "is_fraud": is_fraud, "is_flagged_fraud": False, "status": status,
        "created_at": "2026-12-20T07:37:45.287972Z", "updated_at": "2026-12-20T07:37:45.287972Z",
    }
    return json.dumps({
        "before": None if op == "c" else {**row, "status": "PENDING"},
        "after": row,
        "source": {"lsn": lsn, "txId": 1, "ts_ms": 1797752265752, "snapshot": "false"},
        "op": op,
        "ts_ms": 1797752265811,
    })


@pytest.fixture
def bronze_df(spark):
    """Build a Bronze-shaped DataFrame from a list of raw message values."""

    def make(values: list[str | None]):
        now = datetime(2026, 12, 20, tzinfo=UTC)
        rows = [(None, v, "bank.public.transactions", 0, i, now, now) for i, v in enumerate(values)]
        return spark.createDataFrame(rows, BRONZE_SCHEMA)

    return make
