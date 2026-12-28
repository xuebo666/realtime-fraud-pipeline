-- A single row: the headline pipeline numbers (Power BI KPI cards, README).
with events as (
    select
        count(*)                                              as cdc_events,
        count(*) filter (where op = 'c')                      as insert_events,
        count(*) filter (where op = 'u')                      as update_events,
        count(distinct txn_ref) filter (where op = 'c')       as distinct_inserted_txns,
        min(ingest_time)                                      as first_ingest,
        max(ingest_time)                                      as last_ingest
    from {{ ref('stg_cdc_events') }}
),

silver as (
    select
        count(*)                                              as silver_txns,
        count(*) filter (where was_updated)                   as txns_updated,
        count(*) filter (where status = 'PENDING')            as txns_pending,
        median(insert_latency_s)                              as latency_median_s,
        quantile_cont(insert_latency_s, 0.95)                 as latency_p95_s,
        max(silver_written_at)                                as last_silver_write
    from {{ ref('stg_transactions') }}
)

select
    e.cdc_events,
    e.insert_events,
    e.update_events,
    -- the same txn_ref inserted again (client retries, at-least-once redelivery) and merged away
    e.insert_events - e.distinct_inserted_txns                as duplicate_inserts_removed,
    s.silver_txns,
    s.txns_updated,
    s.txns_pending,
    (select count(*) from {{ ref('stg_dlq') }})               as dlq_rows,
    (select count(*) from {{ ref('stg_mule_alerts') }})       as mule_alerts,
    s.latency_median_s,
    s.latency_p95_s,
    e.first_ingest,
    e.last_ingest,
    s.last_silver_write,
    now()::timestamp                                          as gold_built_at
from events e
cross join silver s
