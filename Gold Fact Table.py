# Databricks notebook source

from pyspark.sql import functions as F

fact_df = spark.table("Taxi.gold.fact_trips")

print("Total Fact Records:", fact_df.count())

fact_df.printSchema()

display(fact_df.limit(10))


# COMMAND ----------


total_records = fact_df.count()

unique_records = fact_df.dropDuplicates().count()

duplicate_records = total_records - unique_records

print("Total Records:", total_records)
print("Unique Records:", unique_records)
print("Duplicate Records:", duplicate_records)


# COMMAND ----------


null_counts = fact_df.select([
    F.count(
        F.when(F.col(c).isNull(), c)
    ).alias(c)
    for c in fact_df.columns
])

display(null_counts)


# COMMAND ----------


print("Fact Table:", fact_df.count())

for table in [
    "dim_date",
    "dim_zone",
    "dim_payment_type",
    "dim_vendor"
]:
    df = spark.table(f"Taxi.gold.{table}")
    print(table, ":", df.count())


# COMMAND ----------


print("GOLD FACT TABLE VALIDATION")

print("Fact Records:", fact_df.count())
print("Duplicate Records:", duplicate_records)

if duplicate_records == 0:
    print("Duplicate Check: PASS")
else:
    print("Duplicate Check: FAIL")

print("Fact Table Verification Completed!")
