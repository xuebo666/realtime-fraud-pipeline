-- Gold must not lose or duplicate transactions: fct row count == Silver row count.
select f.n as fct_rows, s.n as silver_rows
from (select count(*) n from {{ ref('fct_transactions') }}) f,
     (select count(*) n from {{ source('lake', 'silver') }}) s
where f.n <> s.n
