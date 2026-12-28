-- One row per simulated day, including days with no data yet (so Power BI axes don't skip days).
select
    d::date                                                  as date_key,
    row_number() over (order by d)                           as sim_day,
    'Day ' || lpad((row_number() over (order by d))::varchar, 2, '0') as sim_day_label
from generate_series(
    date '{{ var("sim_start_date") }}',
    date '{{ var("sim_start_date") }}' + interval ({{ var("sim_days") }} - 1) day,
    interval 1 day
) as t(d)
