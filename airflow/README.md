# Airflow (batch side)

An [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview) project with four DAGs. Airflow schedules the batch
work only; the Spark stream runs on its own and Airflow just watches it.

| DAG | Schedule | Does |
|---|---|---|
| `dbt_build` | every 30 min | source freshness, then `dbt build`; publishes the `gold_layer` asset only on success |
| `daily_fraud_report` | on the `gold_layer` asset | Markdown report per simulated day in `data/reports/` |
| `stream_health_check` | every 10 min | fails when Silver has not been written for 15 min |
| `delta_maintenance` | hourly | OPTIMIZE + VACUUM (safety rules in `scripts/maintain_delta.py`) |

## Run it
Airflow needs about 2 GB of memory: on an 8 GB machine, stop the CDC stack first (`docker compose stop` in the repo root).

```bash
cd airflow
astro config set postgres.port 5433          # one time: 5432 is the pipeline's own Postgres
astro config set api-server.port 8081        # one time: 8080 is Redpanda Console
astro dev start                              # UI: http://localhost:8081
astro dev pytest                             # DAG tests
astro dev stop
```

## Layout
- `dags/`: thin DAGs that call the scripts in `../scripts/` and dbt. `include/pipeline.py` holds the shared settings.
- `Dockerfile`: Astro Runtime plus a separate virtualenv for dbt, DuckDB and delta-rs, so their packages can't
  conflict with Airflow's.
- `docker-compose.override.yml`: mounts the whole repo into the scheduler, where the tasks run.
- `tests/dags/`: import errors, no catch-up, writers never overlap, report wired to the Gold asset.
