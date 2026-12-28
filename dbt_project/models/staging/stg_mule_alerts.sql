select
    window_start::timestamp as window_start,
    window_end::timestamp   as window_end,
    name_dest,
    transfer_count,
    total_amount,
    fraud_count
from {{ source('lake', 'alerts_mule') }}
