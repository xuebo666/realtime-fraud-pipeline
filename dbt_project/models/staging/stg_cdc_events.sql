-- Bronze: one row per Kafka message. Only the fields needed for pipeline-health metrics are parsed.
-- try() keeps a malformed message (the DLQ cases) from failing the whole query.
select
    "offset"                                              as kafka_offset,
    "partition"                                           as kafka_partition,
    kafka_timestamp::timestamp                            as kafka_timestamp,
    ingest_time::timestamp                                as ingest_time,
    try(json_extract_string(value, '$.op'))               as op,
    try(json_extract_string(value, '$.after.txn_ref'))    as txn_ref
from {{ source('lake', 'bronze') }}
