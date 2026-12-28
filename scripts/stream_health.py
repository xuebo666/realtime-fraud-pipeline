"""Is the streaming pipeline alive? Exit code 0 = healthy, 1 = unhealthy (Airflow marks the task failed).

    python scripts/stream_health.py                 # default: unhealthy if no Silver write for 15 min
    python scripts/stream_health.py --max-age-min 60

Reads only the Delta tables (DuckDB + delta extension, no Spark), so it works from the Airflow container.
It tells apart the two ways the stream breaks:
  - Bronze stale            -> nothing arriving from Kafka (replay stopped, Debezium down, or Spark down)
  - Bronze fresh, Silver stale -> events arrive but the Silver query is stuck or failing
Also reports the DLQ size, so a burst of bad messages shows up here.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb

DELTA = Path(__file__).resolve().parent.parent / "data" / "delta"


def check(max_age_min: float, now: datetime | None = None, delta_root: Path = DELTA) -> dict:
    now = now or datetime.now(UTC)
    con = duckdb.connect()
    con.execute("LOAD delta")
    con.execute("SET TimeZone = 'UTC'")

    def scalar(sql: str):
        return con.execute(sql).fetchall()[0][0]

    def table(name: str) -> str:
        return f"delta_scan('{delta_root / name}')"

    missing = [t for t in ("bronze", "silver", "dlq") if not (delta_root / t / "_delta_log").exists()]
    if missing:
        return {"healthy": False, "problem": f"missing Delta tables: {missing}", "checked_at": now.isoformat()}

    last_bronze = scalar(f"SELECT max(ingest_time) FROM {table('bronze')}")
    last_silver = scalar(f"SELECT max(silver_written_at) FROM {table('silver')}")
    dlq_rows = scalar(f"SELECT count(*) FROM {table('dlq')}")

    def age_min(ts):
        return None if ts is None else round((now - ts).total_seconds() / 60, 1)

    bronze_age, silver_age = age_min(last_bronze), age_min(last_silver)
    if silver_age is None or silver_age > max_age_min:
        if bronze_age is not None and bronze_age <= max_age_min:
            problem = "Bronze is receiving events but Silver is not being written: the Silver query is stuck"
        else:
            problem = "no new events: replay stopped, or Debezium / Redpanda / the Spark job is down"
    else:
        problem = None

    return {
        "healthy": problem is None,
        "problem": problem,
        "last_bronze_ingest": None if last_bronze is None else last_bronze.isoformat(),
        "last_silver_write": None if last_silver is None else last_silver.isoformat(),
        "bronze_age_min": bronze_age,
        "silver_age_min": silver_age,
        "max_age_min": max_age_min,
        "dlq_rows": dlq_rows,
        "checked_at": now.isoformat(),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--max-age-min", type=float, default=15.0, help="Silver older than this = unhealthy")
    args = p.parse_args()
    result = check(args.max_age_min)
    print(json.dumps(result, indent=2))
    sys.exit(0 if result["healthy"] else 1)


if __name__ == "__main__":
    main()
