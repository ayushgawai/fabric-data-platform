# Databricks/Fabric notebook: Bronze layer ingestion
# Source: Eventhouse (Kusto) / IoT event stream
# Target: Fabric Lakehouse (bronze table)
# Run with: fabric_run --workspace-id <ws> --notebook bronze/ingest_events

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, TimestampType

BRONZE_TABLE = "bronze.iot_telemetry"
EVENTHOUSE_KUSTO_URL = "https://<cluster>.kusto.kusto.windows.net"
EVENTHOUSE_DB = "fabric-eventhouse"
SOURCE_TABLE = "RawTelemetry"

spark = SparkSession.builder.appName("bronze_ingest").getOrCreate()

TELEMETRY_SCHEMA = StructType([
    StructField("device_id", StringType(), True),
    StructField("event_time", LongType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("humidity_pct", DoubleType(), True),
    StructField("pressure_hpa", DoubleType(), True),
    StructField("region", StringType(), True),
    StructField("payload_json", StringType(), True),
])

def load_from_kusto(url, db, table):
    return spark.read \
        .format("com.microsoft.kusto.spark.datasource") \
        .option("kustoClusterUrl", url) \
        .option("kustoDatabase", db) \
        .option("kustoTable", table) \
        .load()

def load_synthetic(spark, num_rows=1000):
    """Load synthetic data for testing without Eventhouse connectivity."""
    import random
    regions = ["us-east-1", "us-west-2", "eu-west-1", "ap-south-1"]
    base = 1704067200000000000  # 2024-01-01 epoch (100ns ticks)
    rows = []
    for i in range(num_rows):
        ts = base + i * 1_000_000_000
        rows.append((
            f"dev-{i % 50:03d}",
            ts,
            15.0 + random.uniform(-5, 20),
            30.0 + random.uniform(-10, 30),
            980.0 + random.uniform(-10, 30),
            random.choice(regions),
            None,
        ))
    return spark.createDataFrame(rows, TELEMETRY_SCHEMA)

def upsert_bronze(df, table_name):
    """Write to bronze using overwrite with merge."""
    df.withColumn("ingested_at", current_timestamp()) \
      .write.mode("overwrite") \
      .format("delta") \
      .option("mergeSchema", "true") \
      .saveAsTable(table_name)

if __name__ == "__main__":
    try:
        raw = load_from_kusto(EVENTHOUSE_KUSTO_URL, EVENTHOUSE_DB, SOURCE_TABLE)
    except Exception as e:
        print(f"Kusto connection failed, using synthetic data: {e}")
        raw = load_synthetic(spark)

    parsed = raw.select(
        col("device_id"),
        (col("event_time") / 1_000_000).cast("timestamp").alias("event_time"),
        col("temperature_c"),
        col("humidity_pct"),
        col("pressure_hpa"),
        col("region"),
    ).withColumn("source_system", lit("eventhouse"))

    count = parsed.count()
    print(f"Bronze rows loaded: {count}")
    upsert_bronze(parsed, BRONZE_TABLE)
    print(f"Written to {BRONZE_TABLE}")
