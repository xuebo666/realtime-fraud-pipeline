"""Turn dbt's target/run_results.json into data/sample_gold/dbt_results.parquet (Power BI pipeline-health page).

    python scripts/export_dbt_results.py

One row per model/test from the last `dbt build`: what it was, status (success/pass/warn/fail/error/skipped),
failing row count for tests, run time. Run it after every build, also a failed one: a failed build is exactly
what the health page should show.
"""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
RUN_RESULTS = ROOT / "dbt_project" / "target" / "run_results.json"
OUT = ROOT / "data" / "sample_gold" / "dbt_results.parquet"


def rows(run_results: dict) -> list[tuple]:
    generated_at = run_results["metadata"]["generated_at"]
    out = []
    for r in run_results["results"]:
        uid = r["unique_id"]                   # e.g. test.fraud_gold.unique_fct_transactions_txn_ref.abc123
        resource_type, _, name = uid.split(".")[:3]
        out.append((generated_at, resource_type, name, r["status"], r.get("failures"),
                    round(r.get("execution_time") or 0.0, 3), (r.get("message") or "")[:500]))
    return out


def main() -> None:
    data = rows(json.loads(RUN_RESULTS.read_text()))
    con = duckdb.connect()
    con.execute("""CREATE TABLE r (run_at VARCHAR, resource_type VARCHAR, name VARCHAR, status VARCHAR,
                   failures BIGINT, execution_time_s DOUBLE, message VARCHAR)""")
    con.executemany("INSERT INTO r VALUES (?, ?, ?, ?, ?, ?, ?)", data)
    con.execute(f"""COPY (SELECT run_at::timestamp AS run_at, * EXCLUDE (run_at) FROM r)
                    TO '{OUT}' (FORMAT parquet)""")
    summary = con.execute("SELECT resource_type, status, count(*) FROM r GROUP BY ALL ORDER BY ALL").fetchall()
    print(f"wrote {OUT.relative_to(ROOT)}: {len(data)} rows", summary)


if __name__ == "__main__":
    main()
