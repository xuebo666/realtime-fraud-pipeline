-- Grain: one row per transaction (txn_ref). Account IDs stay here as degenerate dimensions: almost every
-- sender appears only once in PaySim, so a separate account dimension would be as big as this table.
with txns as (
    select * from {{ ref('stg_transactions') }}
),

mule_hits as (
    -- transfers that fall inside a closed mule-alert window for their destination
    select distinct t.txn_ref
    from txns t
    join {{ ref('stg_mule_alerts') }} m
      on t.name_dest = m.name_dest
     and t.event_time >= m.window_start
     and t.event_time <  m.window_end
    where t.type = 'TRANSFER'
)

select
    t.txn_ref,
    t.event_date                    as date_key,
    t.event_time,
    t.event_hour,
    t.sim_day,
    t.type,
    t.amount,
    t.name_orig,
    t.name_dest,
    t.status,
    t.is_fraud,
    t.paysim_flagged,
    t.flag_large_transfer,
    t.flag_account_drained,
    t.flag_balance_mismatch,
    m.txn_ref is not null           as flag_mule_dest,
    t.is_flagged,
    t.was_updated,
    t.created_at,
    t.silver_written_at,
    t.silver_committed_at,
    t.insert_latency_s
from txns t
left join mule_hits m using (txn_ref)
