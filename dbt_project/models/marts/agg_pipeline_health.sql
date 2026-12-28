-- One row per minute of processing time: throughput (Bronze), latency (Silver), errors (DLQ).
with ingest as (
    select
        date_trunc('minute', ingest_time)       as minute,
        count(*)                                as cdc_events,
        count(*) filter (where op = 'c')        as insert_events,
        count(*) filter (where op = 'u')        as update_events
    from {{ ref('stg_cdc_events') }}
    group by 1
),

latency as (
    select
        date_trunc('minute', created_at)               as minute,
        count(*)                                       as txns_measured,
        median(insert_latency_s)                       as latency_median_s,
        quantile_cont(insert_latency_s, 0.95)          as latency_p95_s
    from {{ ref('stg_transactions') }}
    where insert_latency_s is not null
    group by 1
),

dlq as (
    select date_trunc('minute', ingest_time) as minute, count(*) as dlq_rows
    from {{ ref('stg_dlq') }}
    group by 1
)

select
    coalesce(i.minute, l.minute, d.minute) as minute,
    coalesce(i.cdc_events, 0)              as cdc_events,
    coalesce(i.insert_events, 0)           as insert_events,
    coalesce(i.update_events, 0)           as update_events,
    coalesce(l.txns_measured, 0)           as txns_measured,
    l.latency_median_s,
    l.latency_p95_s,
    coalesce(d.dlq_rows, 0)                as dlq_rows
from ingest i
full outer join latency l on l.minute = i.minute
full outer join dlq d     on d.minute = coalesce(i.minute, l.minute)
