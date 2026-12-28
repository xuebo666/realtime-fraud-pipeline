"""Write one Markdown fraud report per simulated day, from the Gold Parquet files.

    python scripts/fraud_report.py           # -> data/reports/sim_day_01.md, sim_day_02.md, ...

Days are grouped by event time (when the transaction happened), not by when it was processed.
A day is marked "complete" once Gold has data from a later day, or its last event is in its final
10 minutes (the stream's watermark). Reports are rewritten every run, so re-running is safe.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
GOLD = ROOT / "data" / "sample_gold"
REPORTS = ROOT / "data" / "reports"


def pct(x) -> str:
    return "n/a" if x is None else f"{x:.2%}"


def money(x) -> str:
    return f"{float(x):,.0f}"


def build(gold: Path = GOLD, out_dir: Path = REPORTS) -> list[Path]:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    fct = f"'{gold}/fct_transactions.parquet'"
    days = con.execute(f"""
        SELECT d.*, (d.date_key < max(d.date_key) OVER ()
                     OR x.last_event >= d.date_key + INTERVAL 23 HOUR + INTERVAL 50 MINUTE) AS complete
        FROM '{gold}/agg_daily_fraud_summary.parquet' d
        JOIN (SELECT date_key, max(event_time) AS last_event FROM {fct} GROUP BY 1) x USING (date_key)
        ORDER BY d.date_key""").fetchall()
    cols = [c[0] for c in con.description]

    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for row in days:
        d = dict(zip(cols, row, strict=True))
        rules = con.execute(f"""
            SELECT r.rule_name, count(*) FILTER (WHERE flag) AS flagged,
                   count(*) FILTER (WHERE flag AND is_fraud) AS tp,
                   sum(amount) FILTER (WHERE flag AND is_fraud) AS caught_amount
            FROM (SELECT 'large_transfer' AS rule_key, flag_large_transfer AS flag, is_fraud, amount
                    FROM {fct} WHERE date_key = ?
                  UNION ALL SELECT 'account_drained', flag_account_drained, is_fraud, amount FROM {fct} WHERE date_key = ?
                  UNION ALL SELECT 'any_rule', is_flagged, is_fraud, amount FROM {fct} WHERE date_key = ?)
            JOIN '{gold}/dim_rule.parquet' r USING (rule_key)
            GROUP BY r.rule_name ORDER BY flagged DESC""", [d["date_key"]] * 3).fetchall()
        mules = con.execute(f"""
            SELECT name_dest, count(*) AS transfers, sum(amount) AS amount
            FROM {fct} WHERE date_key = ? AND flag_mule_dest
            GROUP BY 1 ORDER BY transfers DESC, amount DESC LIMIT 5""", [d["date_key"]]).fetchall()

        lines = [
            f"# Fraud report: simulated day {d['sim_day']} ({d['date_key']})",
            "",
            f"Status: **{'complete' if d['complete'] else 'in progress (day not finished yet)'}**",
            "",
            "| Metric | Value |", "|---|---|",
            f"| Transactions | {d['txn_count']:,} |",
            f"| Amount | {money(d['total_amount'])} |",
            f"| Fraud (label) | {d['fraud_count']:,} ({pct(d['fraud_rate'])}) |",
            f"| Fraud amount | {money(d['fraud_amount'])} |",
            f"| Flagged by rules | {d['flagged_count']:,} |",
            f"| Fraud caught | {d['fraud_caught']:,} (recall {pct(d['recall'])}) |",
            (f"| Fraud amount caught | {money(d['fraud_amount_caught'])} "
             f"({pct(d['fraud_amount_caught'] / d['fraud_amount'] if d['fraud_amount'] else None)}) |"),
            "", "## Rules", "", "| Rule | Flagged | Fraud caught | Precision | Amount caught |", "|---|---|---|---|---|",
            *[f"| {n} | {f:,} | {tp:,} | {pct(tp / f if f else None)} | {money(a or 0)} |" for n, f, tp, a in rules],
            "", "## Top mule destination accounts", "",
        ]
        if mules:
            lines += ["| Account | Transfers in alert windows | Amount |", "|---|---|---|",
                      *[f"| {n} | {t} | {money(a)} |" for n, t, a in mules]]
        else:
            lines.append("No mule alerts this day.")
        path = out_dir / f"sim_day_{d['sim_day']:02d}.md"
        path.write_text("\n".join(lines) + "\n")
        written.append(path)
    return written


def main() -> None:
    for p in build():
        print("wrote", p.relative_to(ROOT))


if __name__ == "__main__":
    main()
