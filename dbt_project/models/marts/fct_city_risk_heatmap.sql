{{ config(location='s3://lakehouse/dbt_marts/' ~ this.name ~ '.parquet') }}

/*
    Fact: fraud rate per city
    Powers the city risk heatmap on the Streamlit dashboard
*/

with staging as (
    select * from {{ ref('stg_transactions') }}
)

select
    city,
    count(*)                                                as total_txns,
    sum(case when is_flagged then 1 else 0 end)             as fraud_count,
    round(
        sum(case when is_flagged then 1 else 0 end) * 100.0
        / count(*), 2
    )                                                       as fraud_rate_pct,
    round(avg(fraud_score), 1)                              as avg_fraud_score,
    round(sum(amount), 2)                                   as total_amount,
    round(sum(case when is_flagged then amount else 0 end), 2) as flagged_amount,
    current_timestamp                                       as dbt_updated_at
from staging
group by city
order by fraud_rate_pct desc
