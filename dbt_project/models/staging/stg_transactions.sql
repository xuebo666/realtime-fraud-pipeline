-- Silver, typed for analysis. Timestamps become plain UTC timestamps (simplest for Power BI).
with silver as (
    select * from {{ source('lake', 'silver') }}
),

merges as (
    select committed_at from {{ ref('stg_silver_commits') }} where operation = 'MERGE'
),

-- A row becomes visible when its MERGE commits. silver_written_at is stamped when the MERGE starts
-- (~2 s earlier), and Spark runs batches one after another, so the row's commit is the first MERGE
-- commit at or after silver_written_at. Only a commit within 5 minutes counts: Delta deletes log files
-- after 30 days, and without the limit a row whose own commit is gone would match a much later MERGE.
silver_with_commit as (
    select
        s.*,
        case when m.committed_at <= s.silver_written_at::timestamp + interval 5 minute
             then m.committed_at end as silver_committed_at
    from silver s
    asof left join merges m on s.silver_written_at::timestamp <= m.committed_at
)

select
    txn_ref,
    txn_id,
    step,
    event_time::timestamp                                         as event_time,
    event_time::date                                              as event_date,
    hour(event_time::timestamp)                                   as event_hour,
    datediff('day', date '{{ var("sim_start_date") }}', event_time::date) + 1 as sim_day,
    type,
    amount,
    name_orig,
    name_dest,
    old_balance_orig,
    new_balance_orig,
    old_balance_dest,
    new_balance_dest,
    is_fraud,
    is_flagged_fraud                                              as paysim_flagged,
    status,
    op = 'u'                                                      as was_updated,
    lsn,
    created_at::timestamp                                         as created_at,
    silver_written_at::timestamp                                  as silver_written_at,
    silver_committed_at,
    -- End-to-end latency: Postgres insert -> row visible in Silver (MERGE commit; MERGE start if the
    -- log entry is gone). Only for rows never updated: an update rewrites the row minutes later.
    case when op <> 'u'
         then epoch(coalesce(silver_committed_at, silver_written_at::timestamp) - created_at::timestamp)
    end                                                           as insert_latency_s,
    flag_large_transfer,
    flag_account_drained,
    flag_balance_mismatch,
    is_flagged
from silver_with_commit
