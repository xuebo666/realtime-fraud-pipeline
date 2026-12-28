"""Replay the PaySim CSV into PostgreSQL as a simulated real-time transaction stream.

Pretends to be a bank's payment app: rows are inserted one at a time in event-time order,
with time sped up, plus deliberate real-world messiness (duplicates, late events, status updates).
Debezium captures every INSERT/UPDATE from Postgres into Kafka.

Example:
    python scripts/replay.py --csv data/raw/paysim.csv --speed 24 --max-days 3
    (--speed 24 => 1 simulated day per real hour)

Continue after an earlier run (no reset needed): days 2-7, 2 simulated days per real hour
    python scripts/replay.py --csv data/raw/paysim.csv --start-day 2 --max-days 6 --speed 48
txn_ref is the CSV row number (T000000001 = first row), so a later start continues the numbering, and the
run refuses to start if Postgres already holds those txn_refs (no accidental double replay).

Check what a run would do without a database or waiting:
    python scripts/replay.py --csv data/raw/paysim.csv --start-day 2 --max-days 6 --dry-run
"""

from __future__ import annotations

import argparse
import csv
import heapq
import itertools
import random
import time
from datetime import UTC, datetime, timedelta

import psycopg2

BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)  # simulated day 1, 00:00 UTC

INSERT_SQL = """
INSERT INTO public.transactions
  (txn_ref, step, event_time, type, amount, name_orig, old_balance_orig, new_balance_orig,
   name_dest, old_balance_dest, new_balance_dest, is_fraud, is_flagged_fraud, status)
VALUES (%(txn_ref)s, %(step)s, %(event_time)s, %(type)s, %(amount)s, %(name_orig)s,
        %(old_balance_orig)s, %(new_balance_orig)s, %(name_dest)s, %(old_balance_dest)s,
        %(new_balance_dest)s, %(is_fraud)s, %(is_flagged_fraud)s, %(status)s)
"""

UPDATE_SQL = """
UPDATE public.transactions SET status = %(status)s, updated_at = now()
WHERE txn_ref = %(txn_ref)s
"""


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", required=True, help="path to the PaySim CSV")
    p.add_argument("--dsn", default="host=localhost port=5432 dbname=bank user=postgres password=postgres")
    p.add_argument("--speed", type=float, default=24.0, help="simulated seconds per real second (24 = 1 day/hour)")
    p.add_argument("--start-day", type=int, default=1, help="first simulated day to replay (1 = from the start)")
    p.add_argument("--max-days", type=float, default=None, help="stop after this many simulated days (from start-day)")
    p.add_argument("--dry-run", action="store_true", help="no database, no waiting: print what would be written")
    p.add_argument("--dup-rate", type=float, default=0.01, help="share of rows re-submitted (client retry)")
    p.add_argument("--late-rate", type=float, default=0.01, help="share of rows delivered 5-30 sim minutes late")
    p.add_argument("--pending-rate", type=float, default=0.05,
                   help="share of TRANSFER/CASH_OUT rows inserted as PENDING then updated")
    p.add_argument("--reverse-rate", type=float, default=0.05, help="share of PENDING rows that end REVERSED")
    p.add_argument("--seed", type=int, default=42)
    return p.parse_args()


def steps(path: str):
    """Yield (step, rows) one PaySim hour at a time (the CSV is ordered by step)."""
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        for step, group in itertools.groupby(reader, key=lambda r: int(r["step"])):
            yield step, list(group)


def to_record(row: dict, txn_ref: str, event_time: datetime, status: str) -> dict:
    return {
        "txn_ref": txn_ref,
        "step": int(row["step"]),
        "event_time": event_time,
        "type": row["type"],
        "amount": row["amount"],
        "name_orig": row["nameOrig"],
        "old_balance_orig": row["oldbalanceOrg"],   # PaySim spells this one "Org"
        "new_balance_orig": row["newbalanceOrig"],
        "name_dest": row["nameDest"],
        "old_balance_dest": row["oldbalanceDest"],
        "new_balance_dest": row["newbalanceDest"],
        "is_fraud": row["isFraud"] == "1",
        "is_flagged_fraud": row["isFlaggedFraud"] == "1",
        "status": status,
    }


def check_not_replayed(cur, first_ref: str) -> None:
    """Refuse to insert txn_refs that an earlier run already inserted."""
    cur.execute("SELECT max(txn_ref), max(step) FROM public.transactions")
    max_ref, max_step = cur.fetchone()
    if max_ref is not None and max_ref >= first_ref:
        raise SystemExit(f"Postgres already has txn_refs up to {max_ref} (step {max_step}); this run would start at "
                         f"{first_ref}. Pick a later --start-day, or reset (see README.md) to replay from scratch.")
    print(f"Postgres has txn_refs up to {max_ref or 'none'} (step {max_step or '-'}); starting at {first_ref}.")


def first_txn_ref(path: str, start_step: int) -> str:
    rows_before = sum(len(rows) for step, rows in steps(path) if step < start_step) if start_step > 1 else 0
    return f"T{rows_before + 1:09d}"


def main() -> None:
    args = parse_args()
    rng = random.Random(args.seed + args.start_day - 1)   # day 1 keeps the original seed
    start_step = (args.start_day - 1) * 24 + 1
    sim_origin = BASE_TIME + timedelta(days=args.start_day - 1)   # the real clock starts here, not on day 1

    if args.dry_run:
        conn = cur = None
    else:
        conn = psycopg2.connect(args.dsn)
        cur = conn.cursor()
        check_not_replayed(cur, first_txn_ref(args.csv, start_step))

    sim_end = sim_origin + timedelta(days=args.max_days) if args.max_days else None
    real_start = time.monotonic()
    seq = itertools.count()          # tie-breaker for the heap
    scheduled: list = []             # (sim_time, seq, action, payload) for late/dup/update events
    stats = {"insert": 0, "duplicate": 0, "late": 0, "update": 0}
    pending_writes, last_commit, last_report = 0, time.monotonic(), time.monotonic()
    row_no = 0
    first_ref = last_ref = None      # first and last txn_ref actually replayed

    def wait_until(sim_time: datetime) -> None:
        """Sleep until the real clock reaches this simulated time (scaled by --speed)."""
        if args.dry_run:
            return
        target = real_start + (sim_time - sim_origin).total_seconds() / args.speed
        delay = target - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    def execute(action: str, payload: dict) -> None:
        nonlocal pending_writes, last_commit
        stats[action] += 1
        if args.dry_run:
            return
        cur.execute(UPDATE_SQL if action == "update" else INSERT_SQL, payload)
        pending_writes += 1
        if pending_writes >= 200 or time.monotonic() - last_commit > 0.5:
            conn.commit()
            pending_writes, last_commit = 0, time.monotonic()

    def flush_scheduled(up_to: datetime) -> None:
        while scheduled and scheduled[0][0] <= up_to:
            sim_time, _, action, payload = heapq.heappop(scheduled)
            wait_until(sim_time)
            execute(action, payload)

    try:
        for step, rows in steps(args.csv):
            if step < start_step:
                row_no += len(rows)          # keep counting, so txn_ref stays the CSV row number
                continue
            hour_start = BASE_TIME + timedelta(hours=step - 1)
            if sim_end and hour_start >= sim_end:
                break
            offsets = sorted(rng.uniform(0, 3600) for _ in rows)   # spread the hour's rows in time order
            for row, offset in zip(rows, offsets):
                row_no += 1
                event_time = hour_start + timedelta(seconds=offset)
                txn_ref = f"T{row_no:09d}"
                first_ref, last_ref = first_ref or txn_ref, txn_ref
                flush_scheduled(event_time)

                risky = row["type"] in ("TRANSFER", "CASH_OUT")
                pending = risky and rng.random() < args.pending_rate
                record = to_record(row, txn_ref, event_time, "PENDING" if pending else "COMPLETED")

                arrive = event_time
                if rng.random() < args.late_rate:
                    # delivered late: arrives 5-30 simulated minutes after it happened
                    arrive = event_time + timedelta(minutes=rng.uniform(5, 30))
                    heapq.heappush(scheduled, (arrive, next(seq), "late", record))
                else:
                    wait_until(event_time)
                    execute("insert", record)

                if rng.random() < args.dup_rate:
                    # client retry: same txn_ref submitted again a few seconds later
                    heapq.heappush(scheduled, (event_time + timedelta(seconds=rng.uniform(1, 20)),
                                               next(seq), "duplicate", dict(record)))
                if pending:
                    final = "REVERSED" if rng.random() < args.reverse_rate else "COMPLETED"
                    # schedule after the row has actually arrived, so the UPDATE never hits a missing row
                    heapq.heappush(scheduled, (arrive + timedelta(minutes=rng.uniform(1, 45)),
                                               next(seq), "update", {"txn_ref": txn_ref, "status": final}))

                if not args.dry_run and time.monotonic() - last_report > 10:
                    print(f"sim={event_time:%Y-%m-%d %H:%M} step={step} {stats}", flush=True)
                    last_report = time.monotonic()

        flush_scheduled(datetime.max.replace(tzinfo=UTC))
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        if conn is not None:
            conn.commit()
            cur.close()
            conn.close()
        if first_ref:
            print(f"txn_ref {first_ref} .. {last_ref}")
        print(f"Done. {stats}")


if __name__ == "__main__":
    main()
