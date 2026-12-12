# Databricks notebook source

from pyspark.sql import functions as F

bronze_df = spark.table("Taxi.bronze.yellow_taxi")
silver_df = spark.table("Taxi.silver.yellow_taxi")
fact_df = spark.table("Taxi.gold.fact_trips")

bronze_count = bronze_df.count()
silver_count = silver_df.count()
fact_count = fact_df.count()

print("Bronze:", bronze_count)
print("Silver:", silver_count)
print("Gold Fact:", fact_count)


# COMMAND ----------


count_validation = spark.createDataFrame([
    ("Bronze", bronze_count),
    ("Silver", silver_count),
    ("Gold Fact", fact_count)
], ["layer", "total_records"])

display(count_validation)


# COMMAND ----------


silver_minus_bronze = silver_count <= bronze_count
fact_minus_silver = fact_count <= silver_count

print("Silver <= Bronze:", silver_minus_bronze)
print("Gold Fact <= Silver:", fact_minus_silver)

if silver_minus_bronze and fact_minus_silver:
    print("COUNT VALIDATION: PASS")
else:
    print("COUNT VALIDATION: FAIL")


# COMMAND ----------


null_count = fact_df.filter(
    F.col("trip_id").isNull() |
    F.col("tpep_pickup_datetime").isNull() |
    F.col("total_amount").isNull()
).count()

duplicate_count = (
    fact_count - fact_df.dropDuplicates(["trip_id"]).count()
)

print("Null Records:", null_count)
print("Duplicate Trip IDs:", duplicate_count)

if null_count == 0 and duplicate_count == 0:
    print("GOLD QUALITY: PASS")
else:
    print("GOLD QUALITY: FAIL")


# COMMAND ----------


validation_results = [
    ("Silver Count Check",
     "PASS" if silver_minus_bronze else "FAIL"),
    ("Gold Count Check",
     "PASS" if fact_minus_silver else "FAIL"),
    ("Null Check",
     "PASS" if null_count == 0 else "FAIL"),
    ("Duplicate Check",
     "PASS" if duplicate_count == 0 else "FAIL")
]

validation_df = spark.createDataFrame(
    validation_results,
    ["validation_name", "status"]
)

display(validation_df)


# COMMAND ----------


# SILVER TABLES
print("========== SILVER TABLES ==========")

silver_tables = [
    row.tableName
    for row in spark.sql("SHOW TABLES IN Taxi.silver").collect()
]

for i, table in enumerate(silver_tables, 1):
    print(f"{i}. Taxi.silver.{table}")


# GOLD TABLES
print("\n========== GOLD TABLES ==========")

gold_tables = [
    row.tableName
    for row in spark.sql("SHOW TABLES IN Taxi.gold").collect()
]

for i, table in enumerate(gold_tables, 1):
    print(f"{i}. Taxi.gold.{table}")


# COMMAND ----------


spark.sql("""
CREATE VOLUME IF NOT EXISTS Taxi.silver.export
""")

print("Volume created successfully!")


# COMMAND ----------

spark.sql("SHOW VOLUMES IN Taxi.silver").show()

# COMMAND ----------


df = spark.table("Taxi.silver.yellow_taxi")

output_path = "/Volumes/Taxi/silver/export/yellow_taxi"

df.write.mode("overwrite").parquet(output_path)

print("Yellow Taxi exported successfully!")
print(output_path)


# COMMAND ----------


df = spark.table("Taxi.silver.yellow_taxi_quarantine")

print("Total Records:", df.count())

output_path = "/Volumes/Taxi/silver/export/yellow_taxi_quarantine"

df.write.mode("overwrite").parquet(output_path)

print("Quarantine table exported successfully!")
print(output_path)


# COMMAND ----------


import os
import zipfile

# Source: Databricks Volume
source_path = "/Volumes/Taxi/silver/export/yellow_taxi"

# Create ZIP on driver
zip_path = "/tmp/yellow_taxi.zip"

with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_STORED) as z:
    for root, dirs, files in os.walk(source_path):
        for file in files:
            full_path = os.path.join(root, file)
            relative_path = os.path.relpath(full_path, source_path)
            z.write(full_path, relative_path)

# Copy ZIP to downloadable location
dbutils.fs.mkdirs("dbfs:/FileStore/downloads")

dbutils.fs.cp(
    "file:" + zip_path,
    "dbfs:/FileStore/downloads/yellow_taxi.zip",
    True
)

# Show PC download link
displayHTML("""
<a href="/files/downloads/yellow_taxi.zip"
   download="yellow_taxi.zip">
   Click Here to Download Yellow Taxi to PC
</a>
""")


# COMMAND ----------

display(spark.table("Taxi.silver.yellow_taxi_quarantine"))

display(spark.table("Taxi.gold.fact_trips"))

display(spark.table("Taxi.gold.dim_date"))

display(spark.table("Taxi.gold.dim_vendor"))

display(spark.table("Taxi.gold.dim_zone"))

display(spark.table("Taxi.gold.dim_payment_type"))

display(spark.table("Taxi.gold.daily_taxi_summary"))

display(spark.table("Taxi.gold.zone_revenue_summary"))

display(spark.table("Taxi.gold.pipeline_logs"))


# COMMAND ----------


# ==========================================
# EXPORT CLEAN SILVER AND GOLD TABLES
# ==========================================

# Silver tables
silver_tables = [
    "yellow_taxi"
]

# Gold tables
gold_tables = [
    "fact_trips",
    "dim_date",
    "dim_vendor",
    "dim_zone",
    "dim_payment_type",
    "daily_taxi_summary",
    "zone_revenue_summary",
    "pipeline_logs"
]

base_path = "/Volumes/Taxi/silver/export"

# Export Silver
print("========== SILVER EXPORT ==========")

for table in silver_tables:
    df = spark.table(f"Taxi.silver.{table}")
    count = df.count()

    path = f"{base_path}/silver/{table}"

    df.write.mode("overwrite").parquet(path)

    print(f"{table} | Records: {count} | EXPORTED")

# Export Gold
print("\n========== GOLD EXPORT ==========")

for table in gold_tables:
    df = spark.table(f"Taxi.gold.{table}")
    count = df.count()

    path = f"{base_path}/gold/{table}"

    df.write.mode("overwrite").parquet(path)

    print(f"{table} | Records: {count} | EXPORTED")

print("\n========== ALL EXPORTS COMPLETED ==========")
