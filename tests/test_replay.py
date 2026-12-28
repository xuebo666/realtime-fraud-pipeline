"""The replay simulator, against a fake Postgres: numbering, injected mess, and the double-replay guard."""

import csv
import sys
from collections import Counter
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

import replay

ROWS_PER_HOUR = 5
HEADER = ["step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig", "nameDest", "oldbalanceDest",
          "newbalanceDest", "isFraud", "isFlaggedFraud"]


class FakePostgres:
    """Stands in for both the connection and the cursor; keeps the rows like the real table would."""

    def __init__(self):
        self.rows, self.updated = [], []

    def cursor(self):
        return self

    def commit(self):
        pass

    close = commit

    def execute(self, sql, params=None):
        if sql == replay.INSERT_SQL:
            self.rows.append(dict(params))
        elif sql == replay.UPDATE_SQL:
            hit = [r for r in self.rows if r["txn_ref"] == params["txn_ref"]]
            assert hit, f"UPDATE before INSERT: {params}"
            for r in hit:
                r["status"] = params["status"]
            self.updated.append(params["txn_ref"])

    def fetchone(self):
        return max((r["txn_ref"] for r in self.rows), default=None), max((r["step"] for r in self.rows), default=None)


@pytest.fixture
def run(tmp_path, monkeypatch):
    path = tmp_path / "paysim.csv"
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        for step in range(1, 73):                     # 3 simulated days
            for i in range(ROWS_PER_HOUR):
                w.writerow([step, ("TRANSFER", "PAYMENT")[i % 2], "10.00", f"C{step}_{i}", 10, 0, "C1", 0, 10, 0, 0])

    def _run(db, *args):
        monkeypatch.setattr(replay.psycopg2, "connect", lambda dsn: db)
        monkeypatch.setattr(sys, "argv", ["replay.py", "--csv", str(path), "--speed", "1e12", *args])
        replay.main()
        return db

    return _run


def refs(first_day, last_day):
    per_day = 24 * ROWS_PER_HOUR
    return {f"T{n:09d}" for n in range((first_day - 1) * per_day + 1, last_day * per_day + 1)}


def test_injected_mess_never_loses_a_transaction(run):
    db = run(FakePostgres(), "--dup-rate", "0.3", "--late-rate", "0.3", "--pending-rate", "0.5")
    counts = Counter(r["txn_ref"] for r in db.rows)
    assert set(counts) == refs(1, 3)                                  # every CSV row arrived
    assert set(counts.values()) == {1, 2}                             # some twice (client retries)
    times = [r["event_time"] for r in db.rows]
    assert times != sorted(times)                                     # some out of order (late events)
    assert db.updated and {r["status"] for r in db.rows} == {"COMPLETED", "REVERSED"}     # no PENDING left


def test_start_day_continues_the_numbering(run):
    db = run(FakePostgres(), "--max-days", "1")
    assert {r["txn_ref"] for r in db.rows} == refs(1, 1)
    run(db, "--start-day", "2", "--max-days", "2")
    assert {r["txn_ref"] for r in db.rows} == refs(1, 3)


def test_refuses_to_replay_the_same_days_twice(run):
    db = run(FakePostgres(), "--max-days", "2")
    before = len(db.rows)
    with pytest.raises(SystemExit, match="already has txn_refs"):
        run(db, "--start-day", "2")
    assert len(db.rows) == before
