-- A data assumption, not a pipeline bug: PaySim fraud only occurs in TRANSFER/CASH_OUT.
-- Warn (don't fail) so a different dataset still builds.
{{ config(severity='warn') }}
select f.type, count(*) as fraud_rows
from {{ ref('fct_transactions') }} f
join {{ ref('dim_txn_type') }} t using (type)
where f.is_fraud and not t.is_risky_type
group by f.type
