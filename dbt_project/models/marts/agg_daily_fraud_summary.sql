-- One row per simulated day that has data. Money sums are cast to DECIMAL(18,2): DuckDB widens sums to
-- DECIMAL(38), which Power BI (max ~28 digits) reads badly. 18 digits covers all of PaySim (~1.1 trillion).
select
    date_key,
    min(sim_day)                                                    as sim_day,
    count(*)                                                        as txn_count,
    sum(amount)::decimal(18,2)                                      as total_amount,
    count(*) filter (where is_fraud)                                as fraud_count,
    coalesce(sum(amount) filter (where is_fraud), 0)::decimal(18,2) as fraud_amount,
    count(*) filter (where is_flagged)                              as flagged_count,
    count(*) filter (where is_flagged and is_fraud)                 as fraud_caught,
    coalesce(sum(amount) filter (where is_flagged and is_fraud), 0)::decimal(18,2) as fraud_amount_caught,
    count(*) filter (where is_fraud) / count(*)                     as fraud_rate,
    count(*) filter (where is_flagged and is_fraud)
        / nullif(count(*) filter (where is_fraud), 0)               as recall
from {{ ref('fct_transactions') }}
group by date_key
