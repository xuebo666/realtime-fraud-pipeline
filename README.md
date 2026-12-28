# Real-Time Payments & Fraud Monitoring Pipeline

[![CI](https://github.com/xuebo666/realtime-fraud-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/xuebo666/realtime-fraud-pipeline/actions/workflows/ci.yml)

An end-to-end streaming data pipeline for a simulated bank. Payments are written to PostgreSQL one at a time,
captured with **Debezium CDC**, streamed through **Kafka (Redpanda)**, processed by **Spark Structured Streaming**
into a **Delta Lake** medallion, modeled with **dbt**, orchestrated with **Airflow**, and reported in **Power BI**.
Rule-based fraud detection is scored against the dataset's fraud labels, so every number is measurable.

![Tour of the Power BI dashboard: four pages, and one rule selected](docs/images/dashboard.gif)

## Results (one simulated week, measured on a laptop)

| | |
|---|---|
| Transactions replayed | **1,930,180** (1,949,348 inserts incl. retries, 42,791 status updates) |
| CDC events processed | **1,992,139**; peak **38,581 events/min** (~640/s) |
| End-to-end latency | **20.4 s median, 25.2 s p95** (Postgres insert → row committed in Silver) |
| Correctness | Silver = Postgres **row for row, every field** (0 differences); 19,168 duplicate inserts merged away; 0 stuck in PENDING |
| Fraud caught | rules flag **98.8% of fraud** (1,881 of 1,904) and **99.8% of fraud dollars**, at 5.5% precision |
| Data quality | 46 dbt checks (models, tests, a unit test); 0 dead-letter rows from real traffic |
| Storage | Silver 4.5 GB → 231 MB after OPTIMIZE + VACUUM (copy-on-write garbage from per-batch MERGE) |

## Architecture

```mermaid
flowchart LR
    A[PaySim CSV] -->|replay.py<br/>time speed-up, retries,<br/>late events, updates| B[(PostgreSQL 16<br/>logical WAL)]
    B -->|Debezium 2.7<br/>CDC| C[[Redpanda<br/>Kafka API]]
    C -->|Spark Structured<br/>Streaming| D[Bronze<br/>raw events]
    D --> E[Silver<br/>MERGE on txn_ref<br/>+ rule flags]
    D --> F[DLQ<br/>unparseable]
    D --> G[Mule alerts<br/>1-hour windows]
    E & F & G -->|dbt + DuckDB| H[Gold<br/>star schema, Parquet]
    H --> I[Power BI<br/>4 pages]
    J{{Airflow}} -.->|dbt build, health check,<br/>daily report, OPTIMIZE/VACUUM| H
```

| Layer | Tool | Role |
|---|---|---|
| Source | PostgreSQL 16 | the "core banking" table, `REPLICA IDENTITY FULL` so updates carry the old row |
| CDC | Debezium 2.7 (Kafka Connect) | turns every INSERT/UPDATE into an event, ordered by log position (LSN) |
| Broker | Redpanda | Kafka-compatible, light enough for an 8 GB laptop |
| Streaming | Spark 3.5 Structured Streaming | three independent queries with their own checkpoints |
| Storage | Delta Lake 3.2 | Bronze / Silver / DLQ / alerts, ACID MERGE |
| Transform | dbt-core 1.12 + dbt-duckdb | DuckDB reads Delta directly; Gold written as Parquet |
| Orchestration | Airflow 3 (Astro CLI) | batch side only: the stream runs on its own |
| BI | Power BI Desktop (`.pbip`) | model and DAX stored as text (TMDL), reviewable in Git |
| Maintenance | delta-rs | OPTIMIZE/VACUUM without Spark, from inside Airflow |

## How the hard parts are handled

**Duplicates and ordering.** The replay deliberately re-sends 1% of transactions (client retries), delivers 1% up
to 30 minutes late, and inserts 5% of risky transfers as `PENDING`, completing or reversing them later. Silver
MERGEs on the business key `txn_ref`, and a row is only replaced by one with a **higher Postgres LSN**, so retries,
out-of-order arrival and reprocessing all end in the same state.

**Exactly-once results.** Kafka offsets live in Spark checkpoints; the MERGE is idempotent; the DLQ append uses
Delta's `txnAppId`/`txnVersion`, so a batch retried after a crash is skipped instead of written twice. Tests make a
batch fail between the two writes, and again after both, then check that the retry loses and doubles nothing.

**Bad data never stops the stream.** Bronze stores the raw message without parsing. Anything that fails parsing
or validation goes to a dead-letter table with a reason (`missing txn_ref`, `bad or missing amount`, ...).

**Event time, not arrival time.** The mule rule counts transfers per receiving account in 1-hour event-time
windows with a 10-minute watermark and `dropDuplicatesWithinWatermark`, so a retry never counts twice.
It reads Bronze, not Silver, because a Delta stream cannot follow rows changed by MERGE.

**Failure isolation.** Each query has its own checkpoint. A supervisor restarts a failed query alone (3 tries
with backoff, reset after 10 healthy minutes); if it keeps failing, the process exits so the health check goes red.

**Latency is measured, not estimated.** dbt reads Silver's Delta transaction log and matches each row to the MERGE
commit that made it visible (`ASOF JOIN`), so latency ends when a reader could actually see the row.

**Disk.** MERGE rewrites files every 10 seconds. One simulated day left 5.7 GB of old files for 44.5 MB of data.
An hourly job compacts and vacuums with safety rules: Bronze, a streaming source, always keeps 7 days; Silver is only
compacted when idle, so it never conflicts with the stream's MERGE.

## Fraud rules

| Rule | Flagged | Precision | Recall | Notes |
|---|---|---|---|---|
| Large transfer (TRANSFER/CASH_OUT > 1M) | 33,159 | 1.8% | 32.0% | catches 85.5% of fraud dollars |
| Account drained (amount = full balance) | 1,863 | **100%** | 97.8% | perfect only because of how PaySim generates fraud |
| **Any rule** (what the pipeline alerts on) | 34,431 | 5.5% | **98.8%** | 99.8% of fraud dollars |
| Mule destination (≥ 4 transfers in 1 h) | 921 | 0% | 0% | demo of windowed streaming; PaySim has no mule fraud |
| Balance mismatch | 36 | 0% | 0% | a data-quality signal, not a fraud rule |

**The trade-off in "any rule".** Account drained alone catches 1,863 frauds with no false alarms. Adding the large
transfer rule catches only 18 more, at the cost of 32,550 false alarms (about 1,800 each), but those 18 are big: they
raise the fraud dollars caught from 93.4% to 99.8%. In production that choice would depend on what a review costs.

Thresholds come from profiling the full 6.36M-row dataset (`notebooks/02_profile_rules.ipynb`).

## Gold layer and dashboard

dbt builds a star schema: `fct_transactions` (one row per transaction) with `dim_date`, `dim_txn_type`, `dim_rule`,
plus aggregates for rule performance, daily fraud, mule accounts and pipeline health (per minute and summary).
Money is `DECIMAL(18,2)` end to end. dbt also exports its own run results, so the dashboard shows whether the last
build passed.

The Power BI report (`powerbi/FraudMonitoring.pbip`) has four pages:

1. **Executive summary**: volume, fraud count and amount, fraud rate, money caught; by day and hour.
2. **Rule performance**: precision, recall and confusion matrix per rule; click a rule to filter the page.
3. **Risk patterns**: fraud vs legitimate by amount band, fraud rate by type, day × hour heatmap, mule accounts.
4. **Pipeline health**: CDC events per minute and latency per run, duplicates removed, dead-letter rows,
   freshness, and every dbt model and test from the last build.

| | |
|---|---|
| ![Executive summary page](docs/images/executive.png) | ![Rule performance page](docs/images/rules.png) |
| ![Risk patterns page](docs/images/risk.png) | ![Pipeline health page](docs/images/pipeline.png) |

## Orchestration (Airflow)

| DAG | Schedule | Does |
|---|---|---|
| `dbt_build` | every 30 min | source freshness, then `dbt build`; publishes the `gold_layer` asset only on success |
| `daily_fraud_report` | on the `gold_layer` asset | Markdown report per simulated day (data-aware scheduling) |
| `stream_health_check` | every 10 min | fails when Silver stops being written, and says whether Kafka or Spark is the cause |
| `delta_maintenance` | hourly | OPTIMIZE + VACUUM with the safety rules above |

Airflow only watches the stream; it doesn't run it. DAGs are thin and call scripts in `scripts/`, which are tested
and can be run by hand.

## Testing and CI

- **31 pytest tests**: parsing, rules, MERGE dedup, crash recovery, watermark behavior, the supervisor, maintenance
  safety rules, the replay simulator, and an **end-to-end test**: 16 sample CDC messages → Spark → Delta → a real `dbt build` → Gold numbers checked.
- **46 dbt checks**: uniqueness, relationships, Gold row count = Silver, a complete confusion matrix, rates in [0, 1],
  and a unit test for the latency join.
- **6 Airflow DAG tests** (no import errors, no catch-up, writers never overlap, report wired to the Gold asset,
  health check without retries), run locally with `astro dev pytest`.
- **GitHub Actions** runs ruff and pytest (including the end-to-end test) on every push and pull request.

## Run it

Requires Docker, Python 3.12 and Java 17. Built and run on an 8 GB Mac, so the stack runs in phases.

```bash
# Setup: download PaySim (kaggle.com/datasets/ealaxi/paysim1) to data/raw/paysim.csv
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt

# 1. Source + CDC
docker compose up -d --wait && ./scripts/register_connector.sh

# 2. Stream (terminal 1) and replay (terminal 2): --speed 24 = one simulated day per real hour
.venv/bin/python -m spark_jobs.run_stream
.venv/bin/python scripts/replay.py --csv data/raw/paysim.csv --speed 24 --max-days 1
.venv/bin/python scripts/replay.py --csv data/raw/paysim.csv --start-day 2 --max-days 6 --speed 48   # continue

# 3. Gold
cd dbt_project && ../.venv/bin/dbt build

# 4. Airflow (stop the CDC stack first to free memory); UI on http://localhost:8081
cd airflow && astro dev start

# Tests
.venv/bin/python -m pytest && .venv/bin/ruff check .
```

To replay from day 1 again, reset everything together: Spark's checkpoints and tables belong to the old Kafka topic.

```bash
docker compose down -v && rm -rf data/delta data/checkpoints
```

**Dashboard only.** The Gold Parquet files are committed, so the dashboard works without running the pipeline. On
Windows, clone the repo and open `powerbi/FraudMonitoring.pbip` in Power BI Desktop. It reads
`C:\realtime-fraud-pipeline\data\sample_gold`. If you cloned somewhere else, change the `GoldFolder` parameter or make a
folder link (PowerShell):

```powershell
New-Item -ItemType Junction -Path C:\realtime-fraud-pipeline -Target <repo>
```

## Repository layout

```
scripts/          replay.py, register_connector.sh, health check, Delta maintenance, report, dbt results export
spark_jobs/       streaming job (run_stream.py), pure transforms, schemas, settings
dbt_project/      staging views over Delta, Gold marts (Parquet), tests, unit test
airflow/          Astro project: 4 DAGs, Dockerfile, DAG tests
powerbi/          FraudMonitoring.pbip (TMDL semantic model + report definition)
tests/            pytest: unit, streaming, operations, end-to-end
notebooks/        dataset profiling and rule threshold analysis
data/sample_gold/ the Gold layer for Power BI (everything else under data/ is git-ignored)
docs/images/      dashboard screenshots and demo GIF
```

## Limitations

- **The data is synthetic.** PaySim is a simulator built from real mobile-money logs. Replaying it into Postgres
  makes a realistic stream, but it isn't production traffic, and some patterns (fraud always drains the account)
  are far easier to catch than real fraud.
- **Single machine.** One Kafka partition and local Spark. The design (keys, checkpoints, idempotent writes)
  carries over to a cluster, but scale was not tested.
- **One week of the 31 days** was replayed, to fit laptop disk and time. Days 3–5 are PaySim's quiet days
  (1,070 / 28,240 / 9,789 transactions), so their fraud rates are high; the dashboard shows counts next to rates.
- **The mule rule finds no fraud** in this data: after day 1, no account receives four transfers in an hour.
  It's kept as a demonstration of windowed, watermarked aggregation.

## Data

[PaySim](https://www.kaggle.com/datasets/ealaxi/paysim1) (Lopez-Rojas et al.), a synthetic mobile-money dataset:
6,362,620 transactions over 743 hours, 8,213 labelled fraud (0.13%). No real customer data is used.

## License

MIT
