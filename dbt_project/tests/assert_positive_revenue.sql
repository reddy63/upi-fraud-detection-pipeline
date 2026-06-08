/*
    Custom test: ensure no transaction amounts are negative
*/

select
    txn_id,
    event_date,
    amount
from {{ ref('stg_transactions') }}
where amount < 0
