-- Every transaction lands in exactly one cell of each rule's confusion matrix.
select r.rule_key
from {{ ref('agg_rule_performance') }} r
cross join (select count(*) n from {{ ref('fct_transactions') }}) f
where r.true_positives + r.false_positives + r.false_negatives + r.true_negatives <> f.n
