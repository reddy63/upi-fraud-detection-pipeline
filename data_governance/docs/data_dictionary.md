# Data Dictionary — UPI Fraud Detection Pipeline

## Overview

This document defines all columns across the pipeline's data layers: Bronze (raw ingestion), Silver (enriched), Gold (fraud scored), and dbt Marts (analytics).

---

## Bronze Layer

**Location:** `s3a://lakehouse/bronze/` (Iceberg on MinIO)
**Format:** Apache Iceberg (Parquet)
**Source:** Spark Structured Streaming from Kafka topic `upi_transactions`

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `txn_id` | STRING | No | Unique transaction UUID |
| `sender_upi` | STRING | No | Sender UPI ID (e.g. name@okaxis) |
| `receiver_upi` | STRING | No | Merchant/receiver UPI ID |
| `sender_name` | STRING | No | Sender's name |
| `amount` | DOUBLE | No | Transaction amount in INR |
| `merchant_category` | STRING | No | Category (food_delivery, grocery, etc.) |
| `city` | STRING | No | City of transaction |
| `device_id` | STRING | No | Device identifier |
| `timestamp` | STRING | No | ISO timestamp from producer |
| `is_new_device` | BOOLEAN | No | True if device not previously seen |
| `hour_of_day` | INTEGER | No | Hour extracted from timestamp (0–23) |
| `ingested_at` | TIMESTAMP | No | Spark ingestion timestamp |

---

## Silver Layer

**Location:** `s3a://lakehouse/silver/` (Iceberg on MinIO)
**Format:** Apache Iceberg (Parquet), partitioned by `event_date`
**Source:** Spark batch `bronze_to_silver.py`

All Bronze columns plus:

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `event_ts` | TIMESTAMP | No | Parsed ISO timestamp |
| `event_date` | DATE | No | Partition key derived from `event_ts` |
| `txn_hour` | INTEGER | No | Extracted hour of transaction |
| `amount_category` | STRING | No | Bucketed amount: low/medium/high/very_high |
| `is_unusual_hour` | BOOLEAN | No | True if hour is between 1 AM and 5 AM |
| `txn_count_last_1hr` | INTEGER | No | Sender's transaction count in rolling 1hr window |
| `amount_mean_last_1hr` | DOUBLE | Yes | Sender's average amount in rolling 1hr window |
| `amount_zscore` | DOUBLE | Yes | Z-score of amount vs sender's 1hr average |
| `is_high_amount` | BOOLEAN | No | True if amount > ₹10,000 |

**Transformations applied:**
- Deduplication by `txn_id` using row_number window function
- Windowed aggregations by `sender_upi` over a 1-hour sliding window
- Z-score calculation for anomaly detection

---

## Gold Layer

**Location:** `s3a://lakehouse/gold/` (Iceberg on MinIO)
**Format:** Apache Iceberg (Parquet), partitioned by `event_date`
**Source:** Spark batch `silver_to_gold.py`

All Silver columns plus:

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `fraud_score` | INTEGER | No | Composite risk score (0–100) |
| `fraud_risk_level` | STRING | No | LOW / MEDIUM / HIGH |
| `fraud_reasons` | STRING | Yes | Comma-separated list of triggered rules |
| `is_flagged` | BOOLEAN | No | True if fraud_score ≥ 70 |
| `scored_at` | TIMESTAMP | No | Timestamp when scoring was applied |

**Fraud Scoring Rules:**

| Rule | Points |
|------|--------|
| New device | +30 |
| Unusual hour (1–5 AM) | +25 |
| Amount z-score > 2.5 | +20 |
| 10+ transactions in last 1 hour | +15 |
| Amount > ₹50,000 | +10 |

---

## dbt Staging — `stg_transactions`

**Materialization:** View
**Source:** Gold Iceberg table via DuckDB S3 reader

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `txn_id` | STRING | No | Unique transaction ID |
| `sender_upi` | STRING | No | Sender UPI ID |
| `amount` | DOUBLE | No | Transaction amount |
| `merchant_category` | STRING | No | Merchant category |
| `city` | STRING | No | City of transaction |
| `fraud_score` | INTEGER | No | Composite fraud score (0–100) |
| `fraud_risk_level` | STRING | No | LOW / MEDIUM / HIGH |
| `is_flagged` | BOOLEAN | No | Fraud flag |
| `event_date` | DATE | No | Transaction date |

---

## dbt Marts

| Model | Description |
|-------|-------------|
| `fct_fraud_by_merchant` | Fraud counts and rates grouped by merchant category |
| `fct_high_risk_users` | Users with highest cumulative fraud scores |
| `fct_hourly_patterns` | Transaction volume and fraud rate by hour of day |
| `fct_city_risk_heatmap` | Fraud counts and average score aggregated by city |
