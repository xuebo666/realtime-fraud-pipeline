-- The rules evaluated in agg_rule_performance. rule_key matches the flag column it comes from.
select * from (values
    ('large_transfer',   'Large transfer',     'fraud rule',   'TRANSFER/CASH_OUT with amount > 1,000,000'),
    ('account_drained',  'Account drained',    'fraud rule',   'amount equals the full sender balance'),
    ('any_rule',         'Large OR drained',   'fraud rule',   'is_flagged: what the pipeline alerts on'),
    ('mule_dest',        'Mule destination',   'demo rule',    '>= 4 transfers to one account in a 1-hour event-time window'),
    ('balance_mismatch', 'Balance mismatch',   'data quality', 'sender balance does not add up after the transaction')
) as t(rule_key, rule_name, rule_kind, description)
