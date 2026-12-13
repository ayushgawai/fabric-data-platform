# Databricks/Fabric notebook: Gold layer star schema
# Input: silver.telemetry_cleaned
# Output: gold fact table + dimension tables
# Creates: fact_telemetry_agg, dim_device, dim_region, dim_datetime, dim_date

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, min, max, sum, stddev, date_format, dayofweek
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, TimestampType

SILVER_TABLE = "silver.telemetry_cleaned"

spark = SparkSession.builder.appName("gold_layer").getOrCreate()

silver = spark.table(SILVER_TABLE).filter(col("dq_flag") == "valid")

# Dimension: dim_device
devices = silver.select("device_id").distinct() \
    .withColumn("device_tier", when(col("device_id").startswith("dev-001"), "premium").otherwise("standard"))
devices.write.mode("overwrite").format("delta").saveAsTable("gold.dim_device")

# Dimension: dim_date
from pyspark.sql.functions import date_add, sequence, explode, date_format, col, lit
dates = spark.sql("SELECT sequence(to_date('2023-01-01'), to_date('2026-12-31'), interval 1 day) as dt") \
    .withColumn("dt", explode(col("dt"))) \
    .withColumn("date_key", date_format(col("dt"), "yyyyMMdd").cast("int")) \
    .withColumn("year", date_format(col("dt"), "yyyy").cast("int")) \
    .withColumn("quarter", date_format(col("dt"), "Q").cast("int")) \
    .withColumn("month", date_format(col("dt"), "MM").cast("int")) \
    .withColumn("month_name", date_format(col("dt"), "MMMM")) \
    .withColumn("day_of_week", date_format(col("dt"), "u").cast("int")) \
    .withColumn("is_weekend", date_format(col("dt"), "u").cast("int").isin([6, 7]))
dates.write.mode("overwrite").format("delta").saveAsTable("gold.dim_date")

# Dimension: dim_region
regions = silver.select("region_norm").distinct() \
    .withColumn("region_key", row_number().over(Window.orderBy("region_norm"))) \
    .withColumn("country", col("region_norm"))
regions.write.mode("overwrite").format("delta").saveAsTable("gold.dim_region")

# Fact: hourly aggregates
fact = silver.groupBy(
    col("device_id"),
    col("event_date"),
    col("event_hour"),
    col("region_norm")
).agg(
    count("*").alias("record_count"),
    avg("temperature_c").alias("avg_temp_c"),
    min("temperature_c").alias("min_temp_c"),
    max("temperature_c").alias("max_temp_c"),
    avg("humidity_pct").alias("avg_humidity"),
    avg("pressure_hpa").alias("avg_pressure_hpa"),
    stddev("temperature_c").alias("stddev_temp"),
)

fact.write.mode("overwrite").format("delta").partitionBy("event_date") \
    .saveAsTable("gold.fact_telemetry_hourly")

print("Gold star schema built:")
print(f"  dim_device: {devices.count()} rows")
print(f"  dim_date: {dates.count()} rows")
print(f"  dim_region: {regions.count()} rows")
print(f"  fact_telemetry_hourly: {fact.count()} rows")
