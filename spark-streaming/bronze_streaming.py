"""
Spark Structured Streaming — Bronze Layer
Reads UPI transactions from Kafka and writes raw data to Iceberg on MinIO.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, IntegerType,
)

# ── Environment ──────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = "kafka:29092"
KAFKA_TOPIC = "upi_transactions"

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
CHECKPOINT_PATH = "s3a://lakehouse/checkpoints/bronze"

# ── Spark Session with Iceberg ───────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("UPI-Bronze-Streaming")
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

# ── Create namespace if not exists ───────────────────────────────────────────
spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg_catalog.lakehouse")

# -- Create bronze table if not exists ------------------------------------------
spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg_catalog.lakehouse.bronze_transactions (
        txn_id          STRING,
        sender_upi      STRING,
        receiver_upi    STRING,
        sender_name     STRING,
        amount          DOUBLE,
        merchant_category STRING,
        city            STRING,
        device_id       STRING,
        timestamp       STRING,
        is_new_device   BOOLEAN,
        hour_of_day     INT,
        ingested_at     TIMESTAMP
    )
    USING iceberg
    LOCATION 's3a://lakehouse/bronze/bronze_transactions'
""")
print("✅ bronze_transactions table ready")

# ── Schema ───────────────────────────────────────────────────────────────────
upi_schema = StructType([
    StructField("txn_id", StringType(), True),
    StructField("sender_upi", StringType(), True),
    StructField("receiver_upi", StringType(), True),
    StructField("sender_name", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("city", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("is_new_device", BooleanType(), True),
    StructField("hour_of_day", IntegerType(), True),
])

# ── Read from Kafka ──────────────────────────────────────────────────────────
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_df = (
    kafka_df
    .select(from_json(col("value").cast("string"), upi_schema).alias("data"))
    .select("data.*")
    .withColumn("ingested_at", current_timestamp())
)


# ── Write to Iceberg via foreachBatch ────────────────────────────────────────
def write_to_iceberg(batch_df, batch_id):
    """Write each micro-batch to Iceberg Bronze table."""
    if batch_df.isEmpty():
        return

    batch_df.writeTo("iceberg_catalog.lakehouse.bronze_transactions") \
        .option("merge-schema", "true") \
        .append()

    print(f"✅ Bronze batch {batch_id}: {batch_df.count()} rows written")


query = (
    parsed_df.writeStream
    .foreachBatch(write_to_iceberg)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

print("🚀 Bronze streaming started — writing to Iceberg on MinIO")
query.awaitTermination()
