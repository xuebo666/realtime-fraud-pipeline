select rule_key, precision, recall, fraud_amount_caught_pct
from {{ ref('agg_rule_performance') }}
where precision not between 0 and 1
   or recall not between 0 and 1
   or fraud_amount_caught_pct not between 0 and 1
