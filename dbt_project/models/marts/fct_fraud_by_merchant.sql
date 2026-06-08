{{ config(location='s3://lakehouse/dbt_marts/' ~ this.name ~ '.parquet') }}

/*
    Fact: fraud rate per merchant category
    Shows which merchant types attract the most fraud
*/

with staging as (
    select * from {{ ref('stg_transactions') }}
)

select
    merchant_category,
    count(*)                                                as total_txns,
    sum(case when is_flagged then 1 else 0 end)             as flagged_txns,
    round(
        sum(case when is_flagged then 1 else 0 end) * 100.0
        / count(*), 2
    )                                                       as fraud_rate_pct,
    round(avg(fraud_score), 1)                              as avg_fraud_score,
    round(sum(amount), 2)                                   as total_amount,
    current_timestamp                                       as dbt_updated_at
from staging
group by merchant_category
order by fraud_rate_pct desc
