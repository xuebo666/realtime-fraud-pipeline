"""Schemas for the Debezium change event and the Bronze table.

Amounts and timestamps are read as strings because that is how Debezium sends them
(decimal.handling.mode=string, TIMESTAMPTZ as ISO-8601 text). They are cast in transforms.parse_events,
so a value that fails to cast becomes null and the row goes to the DLQ instead of crashing the job.
"""

from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

ROW_SCHEMA = StructType([
    StructField("txn_id", LongType()),
    StructField("txn_ref", StringType()),
    StructField("step", IntegerType()),
    StructField("event_time", StringType()),
    StructField("type", StringType()),
    StructField("amount", StringType()),
    StructField("name_orig", StringType()),
    StructField("old_balance_orig", StringType()),
    StructField("new_balance_orig", StringType()),
    StructField("name_dest", StringType()),
    StructField("old_balance_dest", StringType()),
    StructField("new_balance_dest", StringType()),
    StructField("is_fraud", BooleanType()),
    StructField("is_flagged_fraud", BooleanType()),
    StructField("status", StringType()),
    StructField("created_at", StringType()),
    StructField("updated_at", StringType()),
])

SOURCE_SCHEMA = StructType([
    StructField("lsn", LongType()),          # Postgres log position: always increases, so it orders versions
    StructField("txId", LongType()),
    StructField("ts_ms", LongType()),        # when the change was committed in Postgres
    StructField("snapshot", StringType()),
])

ENVELOPE_SCHEMA = StructType([
    StructField("before", ROW_SCHEMA),
    StructField("after", ROW_SCHEMA),
    StructField("source", SOURCE_SCHEMA),
    StructField("op", StringType()),         # c = insert, u = update, r = snapshot read, d = delete
    StructField("ts_ms", LongType()),        # when Debezium processed the change
])

# Bronze keeps the Kafka record as-is, plus where it came from and when Spark received it.
BRONZE_SCHEMA = StructType([
    StructField("key", StringType()),
    StructField("value", StringType()),
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("kafka_timestamp", TimestampType()),
    StructField("ingest_time", TimestampType()),
])
