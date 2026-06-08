<div align="center">

# 🛡️ UPI Fraud Detection Pipeline

**Real-time fraud detection for Indian payment transactions using a modern open-source lakehouse stack**

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python)](https://python.org)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5.3-E25A1C?style=flat-square&logo=apachespark)](https://spark.apache.org)
[![Apache Iceberg](https://img.shields.io/badge/Apache_Iceberg-1.7.1-3E4B5E?style=flat-square)](https://iceberg.apache.org)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-7.5.0-231F20?style=flat-square&logo=apachekafka)](https://kafka.apache.org)
[![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.x-017CEE?style=flat-square&logo=apacheairflow)](https://airflow.apache.org)
[![dbt](https://img.shields.io/badge/dbt-duckdb-FF694B?style=flat-square&logo=dbt)](https://docs.getdbt.com)
[![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?style=flat-square&logo=streamlit)](https://streamlit.io)
[![MinIO](https://img.shields.io/badge/MinIO-S3_Storage-C72E49?style=flat-square&logo=minio)](https://min.io)
[![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)

</div>

---

## 📌 What This Is

An end-to-end **streaming + batch lakehouse pipeline** that simulates, ingests, enriches, scores, and visualises UPI (Unified Payments Interface) transactions for fraud detection — entirely on a local Docker stack using production-grade open-source tools.

**Everything runs locally. No cloud account required.**

---

## ⚡ Live Pipeline Numbers

> Queried directly from MinIO (Apache Iceberg) — snapshot taken 08 Jun 2026

| Metric | Value |
|--------|-------|
| Total Transactions Processed | **6,679,604** |
| Flagged HIGH Risk | **149,504** (2.24%) |
| MEDIUM Risk | **1,412,632** (21.15%) |
| LOW Risk | **5,117,468** (76.61%) |
| Total Transaction Volume | **₹24.35 Billion** |
| Average Transaction Amount | **₹3,645.66** |
| Maximum Transaction Amount | **₹99,998.81** |
| Average Fraud Score | **22.0 / 100** |
| Iceberg Snapshots (Gold table) | **14** |
| Bronze Parquet files | **153** |
| Silver Parquet files | **138** |
| Gold Parquet files | **109** |
| Iceberg tables in PostgreSQL catalog | **3** (bronze · silver · gold) |

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        STREAMING LAYER                          │
│                                                                 │
│  ┌─────────────┐  upi_transactions  ┌──────────────────────┐  │
│  │  Producer   │ ─── Kafka topic ──▶│  Spark Structured    │  │
│  │ (Faker/IN)  │   ~1,000 txn/sec   │  Streaming           │  │
│  │  2% fraud   │  confluent-kafka   │  10-sec micro-batch  │  │
│  └─────────────┘                    └──────────┬───────────┘  │
│                                                │               │
│                                       Bronze Iceberg table     │
└────────────────────────────────────────────────┼───────────────┘
                                                 │
┌────────────────────────────────────────────────▼───────────────┐
│                  BATCH LAYER  (Airflow — @hourly)               │
│                                                                 │
│  Bronze ──▶ bronze_to_silver ──▶ Silver ──▶ silver_to_gold     │
│  · Type cast + timestamp parse      · Rule-based fraud score   │
│  · Amount categorisation            · Risk: HIGH / MED / LOW   │
│  · Unusual-hour flag (1–5 AM)       · is_flagged (score ≥ 70)  │
│  · Z-score per sender (1-hr window) · fraud_reasons array      │
│  · Dedup by txn_id                  · Iceberg auto-compaction  │
│                      │                                         │
│                       ──▶ dbt run ──▶ dbt test ──▶ dbt docs    │
│                           4 mart models on Gold layer           │
└──────────────────────────────────────┬─────────────────────────┘
                                       │
┌──────────────────────────────────────▼─────────────────────────┐
│                       SERVING LAYER                             │
│                                                                 │
│   MinIO (S3) ──▶ DuckDB iceberg_scan() ──▶ Streamlit           │
│   Gold table      Direct Parquet reads      6 analytics tabs    │
└─────────────────────────────────────────────────────────────────┘

Storage: MinIO (s3a://lakehouse/)  ↔  Iceberg JDBC catalog (PostgreSQL 16)
```

---

## 🧱 Tech Stack

| Layer | Technology | Version | Role |
|-------|-----------|---------|------|
| Messaging | Apache Kafka | Confluent 7.5.0 | Transaction event stream |
| Stream Ingest | Spark Structured Streaming | 3.5.3 | Kafka → Bronze Iceberg (10-sec) |
| Batch Processing | Apache Spark | 3.5.3 | Bronze→Silver→Gold enrichment |
| Table Format | Apache Iceberg | 1.7.1 | ACID tables, time travel, compaction |
| Object Storage | MinIO | latest | S3-compatible lakehouse storage |
| Iceberg Catalog | PostgreSQL | 16 | JDBC catalog for table metadata |
| Orchestration | Apache Airflow | 2.x | Hourly pipeline DAG |
| Transformation | dbt-duckdb | — | SQL mart models on Gold layer |
| Analytics Engine | DuckDB | — | Serverless Iceberg reads |
| Dashboard | Streamlit + Plotly | — | Live fraud analytics UI |
| Data Generator | confluent-kafka + Faker | 2.6.1 | Synthetic UPI transactions (IN locale) |

---

## 🔬 Fraud Scoring Model

Each transaction passing through `silver_to_gold.py` is scored by five independent rules:

```
Rule                         Trigger                      Points
──────────────────────────────────────────────────────────────
New Device                   is_new_device = true           +30
Unusual Hour                 txn_hour between 1–5 AM        +25
High Amount Z-Score          amount_zscore > 2.5            +20
High Frequency               > 10 txns in last 1 hr         +15
Very Large Amount            amount > ₹50,000               +10
──────────────────────────────────────────────────────────────
                             Max score (capped)             100
```

| Score | Risk Level | Outcome |
|-------|------------|---------|
| ≥ 70  | 🔴 HIGH    | `is_flagged = true` — appears in dashboard alerts |
| 40–69 | 🟡 MEDIUM  | Tracked, not flagged |
| < 40  | 🟢 LOW     | Cleared |

---

## 📊 Real Output Data

### Risk Distribution — Gold Layer (6.67M rows)

```
LOW     ████████████████████████████████████  76.61%   5,117,468 transactions
MEDIUM  ██████████                            21.15%   1,412,632 transactions
HIGH    █                                     2.24%     149,504 transactions
```

### Fraud Rate by Merchant Category

| Merchant Category | Total Txns | Flagged | Fraud Rate |
|-------------------|------------|---------|------------|
| utility_bill      | 555,726    | 12,636  | **2.27%**  |
| education         | 557,123    | 12,647  | **2.27%**  |
| recharge          | 556,885    | 12,508  | **2.25%**  |
| pharmacy          | 557,706    | 12,547  | **2.25%**  |
| fashion           | 556,663    | 12,490  | **2.24%**  |

### Fraud Rate by City (Top 5)

| City       | Total Txns | Flagged | Fraud Rate | Volume       |
|------------|------------|---------|------------|--------------|
| Lucknow    | 444,724    | 10,155  | **2.28%**  | ₹1.63 Billion |
| Vizag      | 445,587    | 10,119  | **2.27%**  | ₹1.63 Billion |
| Ahmedabad  | 444,943    | 10,051  | **2.26%**  | ₹1.63 Billion |
| Chandigarh | 446,262    | 10,104  | **2.26%**  | ₹1.63 Billion |
| Chennai    | 445,119    | 10,030  | **2.25%**  | ₹1.63 Billion |

### Iceberg Time Travel — 14 Snapshots on Gold Table

```
Snapshot  #1   2026-06-07 12:33:19 UTC
Snapshot  #2   2026-06-07 12:33:50 UTC
Snapshot  #3   2026-06-08 08:52:09 UTC
Snapshot  #4   2026-06-08 08:52:37 UTC
Snapshot  #5   2026-06-08 10:54:09 UTC
Snapshot  #6   2026-06-08 10:54:38 UTC
Snapshot  #7   2026-06-08 11:39:15 UTC
Snapshot  #8   2026-06-08 11:39:43 UTC
Snapshot  #9   2026-06-08 16:04:16 UTC
Snapshot #10   2026-06-08 16:04:33 UTC
Snapshot #11   2026-06-08 17:33:22 UTC
Snapshot #12   2026-06-08 17:33:40 UTC
Snapshot #13   2026-06-08 17:56:10 UTC
Snapshot #14   2026-06-08 17:56:27 UTC  ← current
```

---

## 📂 Project Structure

```
upi-fraud-detection-pipeline/
│
├── producer/
│   ├── producer.py                 # Kafka producer: ~1,000 txn/sec, 2% fraud injection
│   ├── requirements.txt            # confluent-kafka==2.6.1, Faker
│   └── Dockerfile
│
├── spark-streaming/
│   ├── bronze_streaming.py         # Structured Streaming: Kafka → Iceberg (10-sec)
│   └── Dockerfile
│
├── spark-jobs/
│   ├── bronze_to_silver.py         # Enrichment: Z-score, dedup, hour flags
│   └── silver_to_gold.py           # Fraud scoring + risk classification + compaction
│
├── airflow/
│   ├── dags/
│   │   └── upi_fraud_pipeline_dag.py  # @hourly: B→S→G→dbt→docs→upload
│   └── Dockerfile
│
├── dbt_project/
│   ├── models/
│   │   ├── staging/stg_transactions.sql
│   │   └── marts/
│   │       ├── fct_fraud_by_merchant.sql
│   │       ├── fct_high_risk_users.sql
│   │       ├── fct_hourly_patterns.sql
│   │       └── fct_city_risk_heatmap.sql
│   ├── tests/
│   │   ├── assert_no_future_events.sql
│   │   └── assert_positive_revenue.sql
│   └── profiles.yml
│
├── streamlit/
│   ├── app.py                      # 6-tab dashboard (DuckDB → iceberg_scan)
│   └── requirements.txt
│
├── data_governance/
│   ├── data_contracts/upi_fraud_contract.yml
│   ├── schemas/                    # bronze_schema.json, silver_schema.json, gold_schema.json
│   └── docs/data_dictionary.md
│
├── docker-compose.infra.yml        # Kafka, Zookeeper, MinIO, Spark Master + Worker
├── docker-compose.app.yml          # Producer, Spark-Streaming, Streamlit
├── docker-compose.airflow.yml      # Airflow init, webserver, scheduler
├── Makefile                        # One-command operations
└── .env.example                    # Template for all required variables
```

---

## 🚀 Quick Start

### Prerequisites

- Docker Desktop ≥ 24.x with Compose v2
- 8 GB RAM minimum (12 GB recommended for all services)
- Free ports: `8080` `8081` `8501` `9000` `9001` `9092`

### 1 — Clone and configure

```bash
git clone https://github.com/reddy63/upi-fraud-detection-pipeline.git
cd upi-fraud-detection-pipeline
cp .env.example .env
# Set AIRFLOW_ADMIN_PASSWORD in .env
# MinIO defaults (minioadmin) are fine for local dev
```

### 2 — Create shared network

```bash
docker network create infra-net
```

### 3 — Start infrastructure

```bash
make up
# Starts: Kafka, Zookeeper, MinIO, Spark Master+Worker, Producer, Streaming, Streamlit
```

### 4 — Start Airflow (batch + dbt)

```bash
make up-all
# Adds: Airflow init, webserver (8081), scheduler
```

### 5 — Trigger the first batch run

```bash
# Option A — Airflow UI at http://localhost:8081 → trigger upi_fraud_pipeline
# Option B — CLI:
docker exec airflow-scheduler airflow dags trigger upi_fraud_pipeline
```

### 6 — Open the dashboard

```
http://localhost:8501
```

---

## 🌐 Service URLs

| Service | URL | Login |
|---------|-----|-------|
| **Streamlit Dashboard** | http://localhost:8501 | — |
| **Spark Master UI** | http://localhost:8080 | — |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin |
| **Airflow Webserver** | http://localhost:8081 | admin / see `.env` |

---

## 📋 Makefile Commands

```bash
make up               # Start infra + app stacks
make up-all           # Start infra + app + airflow
make down             # Stop all containers
make restart          # down + up
make logs             # Tail app stack logs
make logs-streaming   # Tail spark-streaming container
make logs-producer    # Tail producer container
make dbt-run          # Run dbt models locally
make dbt-test         # Run dbt data quality tests
make dbt-docs         # Generate + serve dbt docs locally
make lint             # black + isort + flake8 checks
make format           # Auto-format code
make governance-check # Validate JSON schemas + YAML contracts
make clean            # Remove __pycache__, dbt artifacts
```

---

## 🔄 Airflow DAG — `upi_fraud_pipeline`

Schedule: `@hourly` | Catchup: off | Retries: 1 (2-min delay)

```
bronze_to_silver   (spark-submit → spark://spark-master:7077)
       │
       ▼
silver_to_gold     (spark-submit → spark://spark-master:7077)
       │
       ▼
   dbt_run         (dbt-duckdb reads Gold Iceberg on MinIO)
       │
       ▼
  dbt_test         (assert_no_future_events, assert_positive_revenue)
       │
       ▼
dbt_docs_generate
       │
       ▼
upload_dbt_docs_to_minio  (boto3 → minio/dbt-docs/)
```

Spark configuration per job: `--driver-memory 2g --executor-memory 2g --executor-cores 2 --shuffle-partitions 20`

---

## 🗄️ Data Layers

### 🥉 Bronze — Raw Ingest
`txn_id · sender_upi · receiver_upi · sender_name · amount · merchant_category · city · device_id · timestamp · is_new_device · hour_of_day · ingested_at`

Append-only. Written every 10 seconds by Spark Structured Streaming. Duplicates resolved in Silver.

### 🥈 Silver — Enriched & Deduplicated
Adds: `event_ts · event_date · txn_hour · amount_category · is_unusual_hour · is_high_amount · txn_count_last_1hr · amount_mean_last_1hr · amount_zscore`

Deduplication: `txn_id` ordered by `ingested_at DESC`. Windowed stats use 1-hour rolling range per sender.

### 🥇 Gold — Fraud Scored
Adds: `fraud_score (0–100) · fraud_risk_level · is_flagged · fraud_reasons`

Source of truth for dashboard and dbt marts. Auto-compacted with Iceberg `rewrite_data_files` after every batch.

---

## 🧪 Data Quality (dbt tests)

| Test | What It Checks |
|------|----------------|
| `assert_no_future_events` | No `event_ts` > current timestamp |
| `assert_positive_revenue` | All `amount` > 0 |
| Schema tests | `not_null` + `unique` on primary keys in all mart models |

---

## 📜 Data Governance

`data_governance/` includes:

- **JSON Schemas** — machine-readable field definitions (types, nullability) for all three layers
- **YAML Data Contract** — SLA, owner, update frequency, downstream consumers
- **Data Dictionary** — human-readable field descriptions

```bash
make governance-check
```

---

## 🔐 Security Notes

- `.env` is gitignored — secrets are never committed
- Airflow admin password uses `${AIRFLOW_ADMIN_PASSWORD}` env var
- No credentials hardcoded in any source file
- PostgreSQL and MinIO credentials passed exclusively via Docker environment

---

## 🧑‍💻 Built By

**Arun Reddy** — Data Engineering Portfolio  
`Python · PySpark · Kafka · Iceberg · MinIO · Airflow · dbt · DuckDB · Streamlit`  
GitHub: [@reddy63](https://github.com/reddy63)

---

*Built with ❤️ in Hyderabad, India — Kafka → Spark → Iceberg (MinIO) → DuckDB → dbt → Streamlit*
