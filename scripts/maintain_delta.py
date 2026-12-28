"""Delta table maintenance: OPTIMIZE (compact small files) and VACUUM (delete files no version needs).

    python scripts/maintain_delta.py                      # VACUUM all tables, keep 7 days of history
    python scripts/maintain_delta.py --optimize --retention-hours 1   # what the hourly Airflow run does
    python scripts/maintain_delta.py --optimize --retention-hours 0   # stream stopped: reclaim all but Bronze
    python scripts/maintain_delta.py --dry-run            # show what would happen, change nothing

Uses delta-rs (the `deltalake` package), so no Spark or Java is needed: it runs inside the Airflow container.

Why the safety rules:
- Bronze is a streaming SOURCE: the Silver and mule queries read it from their checkpoints. If a query is
  behind, or must redo an unfinished batch after a crash, it needs Bronze files that compaction replaced.
  So Bronze always keeps >= 7 days of history, whatever --retention-hours says. Its leftovers are small.
- Nothing streams FROM Silver, DLQ or alerts, so their old files are only needed by readers already running
  (a dbt build, a query) and by time travel. While a table is being written, retention is at least 1 hour:
  an in-flight MERGE or read never needs a file replaced an hour ago. When it's idle, 0 is allowed.
  Run hourly with --retention-hours 1, this keeps Silver's copy-on-write garbage to about one hour's worth
  (one simulated day without it: 5.7 GB of old files for 44.5 MB of data).
- Silver is rewritten by MERGE every micro-batch. Compacting it at the same time can make the stream's MERGE
  conflict and fail, so Silver is only compacted when it hasn't been written for --idle-min minutes.
  Bronze, DLQ and alerts are append-only, so compacting them is safe at any time.
- A requested retention below a table's minimum is raised to the minimum (and reported), not skipped.
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from deltalake import DeltaTable

DELTA = Path(__file__).resolve().parent.parent / "data" / "delta"
TABLES = ("bronze", "silver", "dlq", "alerts_mule")
APPEND_ONLY = {"bronze", "dlq", "alerts_mule"}
STREAM_SOURCES = {"bronze"}         # read by streaming queries through their checkpoints
SAFE_RETENTION_HOURS = 168          # 7 days, the Delta default
ACTIVE_MIN_RETENTION_HOURS = 1      # floor for a table that is being written right now


def min_retention_hours(table: str, idle: bool) -> int:
    if table in STREAM_SOURCES:
        return SAFE_RETENTION_HOURS
    return 0 if idle else ACTIVE_MIN_RETENTION_HOURS


def dir_size_mb(path: Path) -> float:
    return round(sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1e6, 1)


MAINTENANCE_OPS = {"OPTIMIZE", "VACUUM START", "VACUUM END"}


def last_write_age_min(dt: DeltaTable) -> float:
    """Minutes since the last commit that wasn't maintenance (our own OPTIMIZE/VACUUM don't count as writes)."""
    for commit in dt.history(50):                    # newest first; delta-rs 1.x returns a generator
        if commit.get("operation") not in MAINTENANCE_OPS:
            return (datetime.now(UTC).timestamp() * 1000 - commit["timestamp"]) / 60000
    return float("inf")                              # only maintenance in the last 50 commits: idle


def maintain(table: str, *, optimize: bool, retention_hours: int, idle_min: float, dry_run: bool,
             delta_root: Path = DELTA) -> dict:
    path = delta_root / table
    if not (path / "_delta_log").exists():
        return {"table": table, "skipped": "no Delta table"}

    dt = DeltaTable(str(path))
    idle = last_write_age_min(dt) >= idle_min
    out = {"table": table, "version": dt.version(), "files_before": len(dt.file_uris()),
           "disk_mb_before": dir_size_mb(path), "idle": idle}

    if optimize:
        if table in APPEND_ONLY or idle:
            if dry_run:
                out["optimize"] = "would compact"
            else:
                m = dt.optimize.compact()
                out["optimize"] = {"files_removed": m["numFilesRemoved"], "files_added": m["numFilesAdded"]}
                dt = DeltaTable(str(path))
        else:
            out["optimize"] = f"skipped: written in the last {idle_min:g} min (stream running)"

    floor = min_retention_hours(table, idle)
    retention = max(retention_hours, floor)
    if retention != retention_hours:
        why = "streaming source" if table in STREAM_SOURCES else "being written"
        out["retention_raised"] = f"{retention_hours} h -> {retention} h ({why})"
    deleted = dt.vacuum(retention_hours=retention, dry_run=dry_run, enforce_retention_duration=False)
    out["vacuum"] = {"retention_hours": retention,
                     "files_deleted" if not dry_run else "files_would_delete": len(deleted)}

    out["files_after"] = len(DeltaTable(str(path)).file_uris())
    out["disk_mb_after"] = dir_size_mb(path)
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--optimize", action="store_true", help="compact small files before vacuuming")
    p.add_argument("--retention-hours", type=int, default=SAFE_RETENTION_HOURS)
    p.add_argument("--idle-min", type=float, default=15.0, help="a table not written for this long is idle")
    p.add_argument("--tables", nargs="+", default=list(TABLES), choices=TABLES)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    freed = 0.0
    for t in args.tables:
        r = maintain(t, optimize=args.optimize, retention_hours=args.retention_hours,
                     idle_min=args.idle_min, dry_run=args.dry_run)
        print(json.dumps(r))
        freed += r.get("disk_mb_before", 0) - r.get("disk_mb_after", 0)
    # summed from the table folders: macOS reports free disk space with a delay, so it can't be used here
    print(f"disk freed: {freed:.0f} MB")


if __name__ == "__main__":
    main()
