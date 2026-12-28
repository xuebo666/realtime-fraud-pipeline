-- One row per destination account that triggered at least one mule alert.
select
    name_dest,
    count(*)            as alert_windows,
    sum(transfer_count) as transfers_in_alerts,
    max(transfer_count) as max_transfers_in_one_hour,
    sum(total_amount)::decimal(18,2) as amount_in_alerts,   -- 18 digits: Power BI reads DECIMAL(38) badly
    sum(fraud_count)    as fraud_in_alerts,
    min(window_start)   as first_alert_window,
    max(window_start)   as last_alert_window
from {{ ref('stg_mule_alerts') }}
group by name_dest
