# Databricks notebook source

from pyspark.sql import functions as F

silver_df = spark.table("Taxi.silver.yellow_taxi")

print("Silver total records:", silver_df.count())


# COMMAND ----------


required_columns = [
    "vendorid",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "fare_amount",
    "total_amount"
]

null_condition = None

for c in required_columns:
    condition = F.col(c).isNull()

    null_condition = (
        condition if null_condition is None
        else null_condition | condition
    )

null_count = silver_df.filter(null_condition).count()

print("Null records:", null_count)

if null_count == 0:
    print("NULL CHECK: PASS")
else:
    print("NULL CHECK: FAIL")


# COMMAND ----------


duplicate_count = (
    silver_df.count() - silver_df.dropDuplicates().count()
)

print("Duplicate records:", duplicate_count)

if duplicate_count == 0:
    print("DUPLICATE CHECK: PASS")
else:
    print("DUPLICATE CHECK: FAIL")


# COMMAND ----------


invalid_condition = (
    (F.col("fare_amount") < 0) |
    (F.col("total_amount") < 0) |
    (F.col("passenger_count") < 0) |
    (F.col("trip_distance") < 0)
)

invalid_count = silver_df.filter(invalid_condition).count()

print("Invalid records:", invalid_count)

if invalid_count == 0:
    print("INVALID VALUE CHECK: PASS")
else:
    print("INVALID VALUE CHECK: FAIL")


# COMMAND ----------


total_records = silver_df.count()

quality_report = spark.createDataFrame(
    [
        ("Null Check", null_count, "PASS" if null_count == 0 else "FAIL"),
        ("Duplicate Check", duplicate_count, "PASS" if duplicate_count == 0 else "FAIL"),
        ("Invalid Value Check", invalid_count, "PASS" if invalid_count == 0 else "FAIL")
    ],
    ["check_name", "failed_records", "status"]
)

display(quality_report)


# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

bronze_table = "Taxi.bronze.yellow_taxi"
silver_table = "Taxi.silver.yellow_taxi"

spark.sql(f"SHOW TBLPROPERTIES {bronze_table}").show(truncate=False)

# COMMAND ----------

spark.sql(f"""
ALTER TABLE {bronze_table}
SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS Taxi.silver.cdf_checkpoint (
    table_name STRING,
    last_version LONG
)
USING DELTA
""")

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

bronze_table = "Taxi.bronze.yellow_taxi"
silver_table = "Taxi.silver.yellow_taxi"
checkpoint_table = "Taxi.silver.cdf_checkpoint"

pipeline_name = "Yellow_Taxi_ETL"

latest_version = (
    DeltaTable.forName(spark, bronze_table)
    .history(1)
    .select("version")
    .first()["version"]
)

checkpoint_df = spark.table(checkpoint_table)

checkpoint_row = (
    checkpoint_df
    .filter(F.col("pipeline_name") == pipeline_name)
    .select("last_processed_version")
    .first()
)

if checkpoint_row is None:
    checkpoint_version = latest_version
    print("Checkpoint row not found. Starting from current Bronze version.")
else:
    checkpoint_version = checkpoint_row["last_processed_version"]

print("Checkpoint version:", checkpoint_version)
print("Latest Bronze version:", latest_version)

# COMMAND ----------

if latest_version > checkpoint_version:

    cdf_df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", checkpoint_version + 1)
        .option("endingVersion", latest_version)
        .table(bronze_table)
    )

    display(cdf_df)

else:
    print("No new changes available.")

# COMMAND ----------

if latest_version > checkpoint_version:

    changed_df = cdf_df.filter(
        F.col("_change_type").isin(
            "insert", "update_postimage"
        )
    )

    changed_df = changed_df.drop(
        "_change_type",
        "_commit_version",
        "_commit_timestamp"
    )

    changed_df = changed_df.dropna(
        subset=[
            "VendorID",
            "tpep_pickup_datetime",
            "fare_amount",
            "total_amount"
        ]
    ).dropDuplicates()

    changed_df = changed_df.filter(
        (F.col("fare_amount") >= 0) &
        (F.col("total_amount") >= 0) &
        (F.col("passenger_count") >= 0) &
        (F.col("trip_distance") >= 0)
    )

    print("Cleaned incremental records:", changed_df.count())

# COMMAND ----------

if latest_version > checkpoint_version:

    changed_df.write.format("delta") \
        .mode("append") \
        .saveAsTable(silver_table)

    print("Silver append completed!")

# COMMAND ----------

if latest_version > checkpoint_version:

    checkpoint_delta = DeltaTable.forName(
        spark, checkpoint_table
    )

    checkpoint_delta.update(
        condition=f"pipeline_name = '{pipeline_name}'",
        set={
            "last_processed_version": F.lit(latest_version),
            "updated_at": F.current_timestamp()
        }
    )

    print("Checkpoint updated:", latest_version)

# COMMAND ----------

display(
    spark.table(checkpoint_table)
    .filter(F.col("pipeline_name") == pipeline_name)
)

print("Silver count:", spark.table(silver_table).count())