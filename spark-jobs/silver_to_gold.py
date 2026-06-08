"""
Spark Batch — Silver to Gold Layer
Applies rule-based fraud scoring to enriched UPI transactions.

Scoring Rules:
  +30 → is_new_device = true
  +25 → is_unusual_hour = true
  +20 → amount_zscore > 2.5
  +15 → txn_count_last_1hr > 10
  +10 → amount > 50000
  ─────────────────────────────
  Max score = 100
  HIGH   = score >= 70
  MEDIUM = score 40-69
  LOW    = score < 40
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, array, concat_ws,
    to_json, struct, current_timestamp,
)

# ── Environment ──────────────────────────────────────────────────────────────
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgre")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_USER = os.getenv("POSTGRES_USER", "arun")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")
ICEBERG_CATALOG_DB = os.getenv("ICEBERG_CATALOG_DB", "iceberg_catalog")

CATALOG_URI = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{ICEBERG_CATALOG_DB}"
WAREHOUSE_PATH = "s3a://lakehouse/"

# ── Spark Session ────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("UPI-Silver-to-Gold")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.iceberg_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.iceberg_catalog.type", "jdbc")
    .config("spark.sql.catalog.iceberg_catalog.uri", CATALOG_URI)
    .config("spark.sql.catalog.iceberg_catalog.jdbc.user", POSTGRES_USER)
    .config("spark.sql.catalog.iceberg_catalog.jdbc.password", POSTGRES_PASSWORD)
    .config("spark.sql.catalog.iceberg_catalog.warehouse", WAREHOUSE_PATH)
    .config("spark.sql.catalog.iceberg_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.iceberg_catalog.s3.endpoint", MINIO_ENDPOINT)
    .config("spark.sql.catalog.iceberg_catalog.client.region", "us-east-1")
    .config("spark.sql.catalog.iceberg_catalog.s3.access-key-id", MINIO_ACCESS_KEY)
    .config("spark.sql.catalog.iceberg_catalog.s3.secret-access-key", MINIO_SECRET_KEY)
    .config("spark.sql.catalog.iceberg_catalog.s3.path-style-access", "true")
    .config("spark.sql.catalog.iceberg_catalog.jdbc.schema-version", "V1")
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.defaultCatalog", "iceberg_catalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ── Read Silver ──────────────────────────────────────────────────────────────
print("📖 Reading Silver Iceberg table...")
silver_df = spark.table("iceberg_catalog.lakehouse.silver_transactions")

if silver_df.rdd.isEmpty():
    print("⚠️ Silver layer is empty — nothing to process. Exiting.")
    spark.stop()
    exit(0)

# ── Fraud Scoring ────────────────────────────────────────────────────────────
print("🔍 Applying fraud scoring rules...")

scored = silver_df

# Individual rule scores
scored = scored.withColumn(
    "_score_new_device",
    when(col("is_new_device") == True, lit(30)).otherwise(lit(0))
)
scored = scored.withColumn(
    "_score_unusual_hour",
    when(col("is_unusual_hour") == True, lit(25)).otherwise(lit(0))
)
scored = scored.withColumn(
    "_score_zscore",
    when(col("amount_zscore") > 2.5, lit(20)).otherwise(lit(0))
)
scored = scored.withColumn(
    "_score_high_freq",
    when(col("txn_count_last_1hr") > 10, lit(15)).otherwise(lit(0))
)
scored = scored.withColumn(
    "_score_large_amount",
    when(col("amount") > 50000, lit(10)).otherwise(lit(0))
)

# Total fraud score (capped at 100)
scored = scored.withColumn(
    "fraud_score",
    when(
        (col("_score_new_device") + col("_score_unusual_hour") +
         col("_score_zscore") + col("_score_high_freq") +
         col("_score_large_amount")) > 100,
        lit(100)
    ).otherwise(
        col("_score_new_device") + col("_score_unusual_hour") +
        col("_score_zscore") + col("_score_high_freq") +
        col("_score_large_amount")
    )
)

# Risk level
scored = scored.withColumn(
    "fraud_risk_level",
    when(col("fraud_score") >= 70, lit("HIGH"))
    .when(col("fraud_score") >= 40, lit("MEDIUM"))
    .otherwise(lit("LOW"))
)

# Is flagged
scored = scored.withColumn(
    "is_flagged",
    col("fraud_score") >= 70
)

# Fraud reasons as JSON array string
scored = scored.withColumn(
    "fraud_reasons",
    concat_ws(",",
        when(col("_score_new_device") > 0, lit("new_device")),
        when(col("_score_unusual_hour") > 0, lit("unusual_hour")),
        when(col("_score_zscore") > 0, lit("high_amount_zscore")),
        when(col("_score_high_freq") > 0, lit("high_frequency")),
        when(col("_score_large_amount") > 0, lit("large_amount")),
    )
)

# Drop intermediate score columns
gold_df = scored.drop(
    "_score_new_device", "_score_unusual_hour",
    "_score_zscore", "_score_high_freq", "_score_large_amount"
)

# ── Write to Gold Iceberg table ─────────────────────────────────────────────
print("✍️ Writing Gold Iceberg table...")

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.lakehouse")

from pyspark.sql.utils import AnalysisException
try:
    spark.table("iceberg_catalog.lakehouse.gold_transactions")
    table_exists = True
except AnalysisException:
    table_exists = False

if table_exists:
    gold_df.writeTo("iceberg_catalog.lakehouse.gold_transactions") \
        .option("merge-schema", "true") \
        .overwritePartitions()
else:
    gold_df.writeTo("iceberg_catalog.lakehouse.gold_transactions") \
        .option("merge-schema", "true") \
        .using("iceberg") \
        .tableProperty("write.target-file-size-bytes", "134217728") \
        .create()

# ── Auto-compaction ──────────────────────────────────────────────────────────
print("🗜️ Running Iceberg auto-compaction...")
try:
    spark.sql(
        "CALL iceberg_catalog.system.rewrite_data_files("
        "table => 'lakehouse.gold_transactions')"
    )
    print("✅ Auto-compaction complete")
except Exception as e:
    print(f"⚠️ Auto-compaction skipped: {e}")

row_count = gold_df.count()
flagged_count = gold_df.filter(col("is_flagged")).count()
print(f"✅ Gold layer complete — {row_count} total rows, {flagged_count} flagged")

spark.stop()
