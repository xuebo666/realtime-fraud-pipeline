-- Confusion matrix + precision/recall per rule, measured against PaySim's is_fraud label.
with f as (select * from {{ ref('fct_transactions') }}),

per_rule as (
    select 'large_transfer'   as rule_key, flag_large_transfer   as flagged, is_fraud, amount from f
    union all
    select 'account_drained',               flag_account_drained,          is_fraud, amount from f
    union all
    select 'any_rule',                      is_flagged,                    is_fraud, amount from f
    union all
    select 'mule_dest',                     flag_mule_dest,                is_fraud, amount from f
    union all
    select 'balance_mismatch',              flag_balance_mismatch,         is_fraud, amount from f
),

counts as (
    select
        rule_key,
        count(*) filter (where flagged)                         as flagged_count,
        count(*) filter (where flagged and is_fraud)            as true_positives,
        count(*) filter (where flagged and not is_fraud)        as false_positives,
        count(*) filter (where not flagged and is_fraud)        as false_negatives,
        count(*) filter (where not flagged and not is_fraud)    as true_negatives,
        coalesce(sum(amount) filter (where flagged and is_fraud), 0)::decimal(18,2) as fraud_amount_caught,  -- 18 digits for Power BI
        coalesce(sum(amount) filter (where is_fraud), 0)::decimal(18,2) as fraud_amount_total
    from per_rule
    group by rule_key
)

select
    c.*,
    true_positives / nullif(true_positives + false_positives, 0)  as precision,
    true_positives / nullif(true_positives + false_negatives, 0)  as recall,
    fraud_amount_caught / nullif(fraud_amount_total, 0)           as fraud_amount_caught_pct
from counts c
