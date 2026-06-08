{{ config(location='s3://lakehouse/dbt_marts/' ~ this.name ~ '.parquet') }}

/*
    Fact: users with repeated fraud flags
    Identifies high-risk senders across the pipeline
*/

with staging as (
    select * from {{ ref('stg_transactions') }}
)

select
    sender_upi,
    sender_name,
    city,
    count(*)                                                as total_txns,
    sum(case when is_flagged then 1 else 0 end)             as flagged_count,
    round(avg(fraud_score), 1)                              as avg_fraud_score,
    round(sum(case when is_flagged then amount else 0 end), 2) as flagged_amount,
    max(event_ts)                                           as last_txn_at,
    current_timestamp                                       as dbt_updated_at
from staging
group by sender_upi, sender_name, city
having sum(case when is_flagged then 1 else 0 end) >= 2
order by avg_fraud_score desc
