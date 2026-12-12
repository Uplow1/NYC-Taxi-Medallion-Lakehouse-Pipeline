# Databricks notebook source
from pyspark.sql import functions as F

silver_df = spark.table("Taxi.silver.yellow_taxi")

silver_df.printSchema()

# COMMAND ----------

dim_date = (
    silver_df
    .select(
        F.to_date("tpep_pickup_datetime").alias("date"),
        F.year("tpep_pickup_datetime").alias("year"),
        F.month("tpep_pickup_datetime").alias("month"),
        F.dayofmonth("tpep_pickup_datetime").alias("day")
    )
    .dropDuplicates()
)

dim_date = dim_date.orderBy("date")

display(dim_date.limit(10))

# COMMAND ----------

dim_date.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("Taxi.gold.dim_date")

print("dim_date created!")

# COMMAND ----------


# STEP 1 + STEP 2 + STEP 3
# Find all schemas and tables

schemas = ["bronze", "silver", "gold"]

for schema in schemas:

    print("\n==============================")
    print(f" {schema.upper()} TABLES")
    print("==============================")

    tables = spark.sql(
        f"SHOW TABLES IN Taxi.{schema}"
    )

    tables.show(100, truncate=False)

print("\nAll table listing completed!")


# COMMAND ----------


# Check existing Gold dimension tables

tables = [
    "dim_date",
    "dim_zone",
    "dim_payment_type",
    "dim_vendor"
]

for table in tables:

    print(f"\n========== {table} ==========")

    df = spark.table(f"Taxi.gold.{table}")

    print("Total Records:", df.count())

    df.printSchema()

    display(df.limit(5))


# COMMAND ----------

spark.sql("SHOW TABLES IN Taxi.gold").show(truncate=False)

# COMMAND ----------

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

for table in gold_tables:
    print(f"\n========== {table.upper()} ==========")
    spark.table(f"Taxi.gold.{table}").show(5, truncate=False)

# COMMAND ----------

for table in gold_tables:
    print(f"\n========== {table.upper()} SCHEMA ==========")
    spark.table(f"Taxi.gold.{table}").printSchema()

# COMMAND ----------

for table in gold_tables:
    print(f"\n========== {table.upper()} SCHEMA ==========")
    spark.table(f"Taxi.gold.{table}").printSchema()

# COMMAND ----------

for table in gold_tables:
    path = f"/Volumes/Taxi/silver/export/gold/{table}"

    print(f"\n===== {table.upper()} =====")
    display(dbutils.fs.ls(path))