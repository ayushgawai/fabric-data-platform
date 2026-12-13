# Databricks/Fabric notebook: Silver layer transformations
# Input: bronze.iot_telemetry
# Output: silver.telemetry_cleaned
# Drops duplicates, fixes nulls, adds derived columns

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, isnull, to_date, hour, unix_timestamp, lower
from pyspark.sql.window import Window

BRONZE_TABLE = "bronze.iot_telemetry"
SILVER_TABLE = "silver.telemetry_cleaned"

spark = SparkSession.builder.appName("silver_transform").getOrCreate()

# Read bronze
bronze = spark.table(BRONZE_TABLE)

# Deduplicate on device_id + event_time keeping latest ingested_at
w = Window.partitionBy("device_id", "event_time").orderBy(col("ingested_at").desc())
deduped = bronze.withColumn("_rank", row_number().over(w)).filter(col("_rank") == 1).drop("_rank")

# Data quality: flag and filter
clean = deduped.withColumn(
    "dq_flag",
    when(col("temperature_c").isNull() | isnan(col("temperature_c")), "null_temp")
    .when(col("humidity_pct").isNull() | isnan(col("humidity_pct")), "null_humidity")
    .when(col("pressure_hpa").isNull() | isnan(col("pressure_hpa")), "null_pressure")
    .when(col("temperature_c") < -50 | col("temperature_c") > 80, "out_of_range_temp")
    .when(col("humidity_pct") < 0 | col("humidity_pct") > 100, "out_of_range_humidity")
    .when(col("pressure_hpa") < 800 | col("pressure_hpa") > 1100, "out_of_range_pressure")
    .otherwise("valid")
)

# Impute nulls with median approximations
medians = clean.groupBy("device_id").agg(
    expr("percentile_approx(temperature_c, 0.5)").alias("median_temp"),
    expr("percentile_approx(humidity_pct, 0.5)").alias("median_humidity"),
    expr("percentile_approx(pressure_hpa, 0.5)").alias("median_pressure"),
)
imputed = clean.join(broadcast(medians), "device_id", "left") \
    .withColumn("temperature_c", when(col("temperature_c").isNull(), col("median_temp")).otherwise(col("temperature_c"))) \
    .withColumn("humidity_pct", when(col("humidity_pct").isNull(), col("median_humidity")).otherwise(col("humidity_pct"))) \
    .withColumn("pressure_hpa", when(col("pressure_hpa").isNull(), col("median_pressure")).otherwise(col("pressure_hpa")))

# Derived columns
final = imputed.withColumn("event_date", to_date(col("event_time"))) \
    .withColumn("event_hour", hour(col("event_time"))) \
    .withColumn("region_norm", lower(col("region"))) \
    .withColumn("temp_bucket", when(col("temperature_c") < 0, "freezing")
               .when(col("temperature_c") < 15, "cold")
               .when(col("temperature_c") < 25, "mild")
               .when(col("temperature_c") < 35, "warm")
               .otherwise("hot"))

valid_count = final.filter(col("dq_flag") == "valid").count()
invalid_count = final.filter(col("dq_flag") != "valid").count()
print(f"Silver clean rows: {valid_count}, flagged: {invalid_count}")

final.write.mode("overwrite") \
    .format("delta") \
    .partitionBy("event_date", "region_norm") \
    .saveAsTable(SILVER_TABLE)
print(f"Written to {SILVER_TABLE}")
