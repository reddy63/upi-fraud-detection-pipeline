"""
Spark Batch — Bronze to Silver Layer
Enriches raw UPI transactions with windowed aggregations and anomaly flags.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, to_date, hour, when, lit,
    count, avg, stddev, current_timestamp,
    row_number, concat_ws,
)
from pyspark.sql.window import Window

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
    .appName("UPI-Bronze-to-Silver")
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

# ── Read Bronze ──────────────────────────────────────────────────────────────
print("📖 Reading Bronze Iceberg table...")
bronze_df = spark.table("iceberg_catalog.lakehouse.bronze_transactions")

if bronze_df.rdd.isEmpty():
    print("⚠️ Bronze layer is empty — nothing to process. Exiting.")
    spark.stop()
    exit(0)

# ── Type casting & basic enrichment ──────────────────────────────────────────
enriched = (
    bronze_df
    .withColumn("event_ts", to_timestamp(col("timestamp")))
    .withColumn("event_date", to_date(col("event_ts")))
    .withColumn("txn_hour", hour(col("event_ts")))
    .withColumn(
        "amount_category",
        when(col("amount") < 500, lit("low"))
        .when(col("amount") < 2000, lit("medium"))
        .when(col("amount") < 10000, lit("high"))
        .otherwise(lit("very_high"))
    )
    .withColumn(
        "is_unusual_hour",
        (col("txn_hour") >= 1) & (col("txn_hour") <= 5)
    )
    .withColumn(
        "is_high_amount",
        col("amount") > 10000
    )
)

# ── Deduplication by txn_id ──────────────────────────────────────────────────
dedup_window = Window.partitionBy("txn_id").orderBy(col("ingested_at").desc())
enriched = (
    enriched
    .withColumn("_row_num", row_number().over(dedup_window))
    .filter(col("_row_num") == 1)
    .drop("_row_num")
)

# ── Windowed aggregations per sender (last 1 hour) ───────────────────────────
sender_window = (
    Window
    .partitionBy("sender_upi")
    .orderBy(col("event_ts").cast("long"))
    .rangeBetween(-3600, 0)  # 1 hour in seconds
)

enriched = (
    enriched
    .withColumn("txn_count_last_1hr", count("*").over(sender_window))
    .withColumn("amount_mean_last_1hr", avg("amount").over(sender_window))
)

# ── Z-score calculation ─────────────────────────────────────────────────────
sender_stats_window = (
    Window
    .partitionBy("sender_upi")
    .orderBy(col("event_ts").cast("long"))
    .rangeBetween(-3600, 0)
)

enriched = enriched.withColumn(
    "_amount_stddev", stddev("amount").over(sender_stats_window)
)
enriched = enriched.withColumn(
    "amount_zscore",
    when(
        (col("_amount_stddev").isNull()) | (col("_amount_stddev") == 0),
        lit(0.0)
    ).otherwise(
        (col("amount") - col("amount_mean_last_1hr")) / col("_amount_stddev")
    )
).drop("_amount_stddev")

# ── Write to Silver Iceberg table ────────────────────────────────────────────
print("✍️ Writing Silver Iceberg table...")

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.lakehouse")

# Pre-create silver table if not exists to avoid createOrReplace JIT crash
from pyspark.sql.utils import AnalysisException
try:
    spark.table("iceberg_catalog.lakehouse.silver_transactions")
    table_exists = True
except AnalysisException:
    table_exists = False

if table_exists:
    enriched.writeTo("iceberg_catalog.lakehouse.silver_transactions") \
        .option("merge-schema", "true") \
        .overwritePartitions()
else:
    enriched.writeTo("iceberg_catalog.lakehouse.silver_transactions") \
        .option("merge-schema", "true") \
        .using("iceberg") \
        .tableProperty("write.target-file-size-bytes", "134217728") \
        .create()

row_count = enriched.count()
print(f"✅ Silver layer complete — {row_count} rows written")

spark.stop()
