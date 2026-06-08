/*
    Staging: clean and standardize Gold UPI transactions
    Source: Iceberg Gold layer on MinIO (via DuckDB iceberg_scan)
*/

-- Point to the latest metadata file directly to avoid version-guessing
-- Path: s3://lakehouse/lakehouse/gold_transactions/metadata/<latest>.metadata.json

with source as (
    select * from iceberg_scan('s3://lakehouse/lakehouse/gold_transactions')
),

cleaned as (
    select
        txn_id,
        sender_upi,
        receiver_upi,
        sender_name,
        amount,
        merchant_category,
        city,
        device_id,
        event_ts,
        event_date,
        txn_hour,
        amount_category,
        is_unusual_hour,
        is_new_device,
        is_high_amount,
        txn_count_last_1hr,
        amount_mean_last_1hr,
        amount_zscore,
        fraud_score,
        fraud_risk_level,
        fraud_reasons,
        is_flagged,
        current_timestamp as dbt_loaded_at
    from source
    where txn_id is not null
      and event_date is not null
)

select * from cleaned
