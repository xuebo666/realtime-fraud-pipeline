"""Shared settings: Spark session, table paths and rule thresholds.

Thresholds were measured on the full PaySim file (see notebooks/02_profile_rules.ipynb).
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"

# --- Kafka (Redpanda) -------------------------------------------------------------------------
KAFKA_BOOTSTRAP = "localhost:19092"          # the "external" listener in docker-compose.yml
TOPIC = "bank.public.transactions"            # Debezium: <topic.prefix>.<schema>.<table>
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"  # must match the pyspark version
MAX_OFFSETS_PER_TRIGGER = 50_000              # caps one micro-batch so a backlog can't exhaust 8 GB

# --- Delta tables and checkpoints (all git-ignored under data/) -------------------------------
BRONZE_PATH = str(DATA / "delta" / "bronze")
SILVER_PATH = str(DATA / "delta" / "silver")
DLQ_PATH = str(DATA / "delta" / "dlq")
MULE_PATH = str(DATA / "delta" / "alerts_mule")
CKPT_BRONZE = str(DATA / "checkpoints" / "bronze")
CKPT_SILVER = str(DATA / "checkpoints" / "silver")
CKPT_MULE = str(DATA / "checkpoints" / "mule")

TRIGGER_INTERVAL = "10 seconds"

# --- Fraud rules ------------------------------------------------------------------------------
RISKY_TYPES = ("TRANSFER", "CASH_OUT")        # the only types with fraud in PaySim
LARGE_TRANSFER_THRESHOLD = 1_000_000          # 130,507 hits, 2,706 fraud: precision 2.1%, recall 33%
MULE_WINDOW = "1 hour"
MULE_MIN_TRANSFERS = 4                        # alert when one account receives >= 4 transfers in 1 hour
WATERMARK_DELAY = "10 minutes"                # how long to wait for late events (event time)


def get_spark(app: str = "fraud-stream", kafka: bool = True, master: str = "local[4]") -> SparkSession:
    """Local Spark session with Delta Lake (and the Kafka connector when kafka=True).

    Memory settings only take effect when this is the first session in the Python process.
    """
    # Spark's Python workers must run the same Python as this driver (.venv 3.12), not the system python3.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    # All times are UTC. Without this, collect() converts timestamps to the computer's local zone.
    os.environ["TZ"] = "UTC"
    time.tzset()
    builder = (
        SparkSession.builder.appName(app)
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")        # default 200 is far too many on one laptop
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(DATA / "spark-warehouse"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PACKAGE] if kafka else []).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
