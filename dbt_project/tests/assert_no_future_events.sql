/*
    Custom test: ensure no events have future dates
*/

select
    txn_id,
    event_date
from {{ ref('stg_transactions') }}
where event_date > current_date
