FROM astrocrpublic.azurecr.io/runtime:3.4-2
# Pipeline tools in their own virtualenv, so dbt's pins don't fight Airflow's.
RUN python -m venv /usr/local/airflow/pipeline_venv \
 && /usr/local/airflow/pipeline_venv/bin/pip install --no-cache-dir -r /usr/local/airflow/include/pipeline-requirements.txt \
 && /usr/local/airflow/pipeline_venv/bin/python -c "import duckdb; duckdb.connect().execute('INSTALL delta')"

