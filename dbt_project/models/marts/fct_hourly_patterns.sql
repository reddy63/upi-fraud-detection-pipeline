{{ config(location='s3://lakehouse/dbt_marts/' ~ this.name ~ '.parquet') }}

/*
    Fact: fraud volume by hour of day
    Reveals temporal patterns in fraudulent activity
*/

with staging as (
    select * from {{ ref('stg_transactions') }}
)

select
    txn_hour,
    count(*)                                                as total_txns,
    sum(case when is_flagged then 1 else 0 end)             as fraud_count,
    round(
        sum(case when is_flagged then 1 else 0 end) * 100.0
        / count(*), 2
    )                                                       as fraud_rate_pct,
    round(avg(fraud_score), 1)                              as avg_fraud_score,
    round(avg(amount), 2)                                   as avg_amount,
    current_timestamp                                       as dbt_updated_at
from staging
group by txn_hour
order by txn_hour
