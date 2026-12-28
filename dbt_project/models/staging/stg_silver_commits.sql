-- One row per Silver commit, from the Delta log. Log files are kept for 30 days (Delta default);
-- rows whose commit is gone fall back to silver_written_at in stg_transactions (see its 5-minute limit).
select
    epoch_ms(json_extract_string(json, '$.commitInfo.timestamp')::bigint)                    as committed_at,
    json_extract_string(json, '$.commitInfo.operation')                                      as operation,
    json_extract_string(json, '$.commitInfo.operationMetrics.executionTimeMs')::bigint       as execution_ms
from {{ source('lake_log', 'silver') }}
where json_extract(json, '$.commitInfo') is not null
