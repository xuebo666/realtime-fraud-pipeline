select
    kafka_offset,
    error_reason,
    ingest_time::timestamp as ingest_time
from {{ source('lake', 'dlq') }}
