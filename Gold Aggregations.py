# Databricks notebook source

from pyspark.sql import functions as F

fact_df = spark.table("Taxi.gold.fact_trips")

fact_df.printSchema()


# COMMAND ----------

from pyspark.sql import functions as F

fact_df = spark.table("Taxi.gold.fact_trips")

daily_summary = (
    fact_df
    .groupBy(
        F.to_date("tpep_pickup_datetime").alias("trip_date")
    )
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue")
    )
    .orderBy("trip_date")
)

display(daily_summary.limit(10))

# COMMAND ----------

daily_summary.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("Taxi.gold.daily_taxi_summary")

print("Daily Taxi Summary completed!")

# COMMAND ----------

fact_df.printSchema()

# COMMAND ----------


from pyspark.sql import functions as F

fact_df = spark.table("Taxi.gold.fact_trips")

zone_summary = (
    fact_df
    .groupBy("PULocationID")
    .agg(
        F.count("trip_id").alias("total_trips"),
        F.round(
            F.sum("total_amount"), 2
        ).alias("total_revenue")
    )
    .withColumnRenamed(
        "PULocationID", "pickup_location_id"
    )
    .orderBy("pickup_location_id")
)

display(zone_summary.limit(10))


# COMMAND ----------


zone_summary.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("Taxi.gold.zone_revenue_summary")

print("Zone-wise Revenue Summary created!")


# COMMAND ----------


tables = [
    "daily_taxi_summary",
    "zone_revenue_summary"
]

for table in tables:

    df = spark.table(f"Taxi.gold.{table}")

    print("\nTable:", table)
    print("Total Records:", df.count())

    display(df.limit(5))


# COMMAND ----------

path = "/Volumes/Taxi/silver/export/gold/fact_trips"

files = dbutils.fs.ls(path)

for f in files:
    if f.name.endswith(".parquet"):
        print("FILE:", f.name)
        print("SIZE (MB):", round(f.size / (1024*1024), 2))
        displayHTML(f"""
        <a href="/files/{f.path.split('/')[-1]}"
           target="_blank">
           Open / Download {f.name}
        </a>
        """)

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/Taxi/silver/export/gold/fact_trips"))

# COMMAND ----------

displayHTML("""
<div style="padding:20px; border:1px solid #ccc; border-radius:8px;">
    <h3>FACT_TRIPS.parquet</h3>
    <p>File Size: 75.6 MB</p>
    <a href="/files/fact_trips.parquet"
       download="fact_trips.parquet"
       style="background:#0875e1;color:white;padding:12px 20px;
       text-decoration:none;border-radius:5px;">
       DOWNLOAD FILE
    </a>
</div>
""")

# COMMAND ----------

display(
    dbutils.fs.ls(
        "dbfs:/Volumes/Taxi/silver/export/gold/fact_trips"
    )
)

# COMMAND ----------

display(spark.sql("""
SELECT *
FROM gold.fact_trips
"""))

# COMMAND ----------

display(spark.sql("SHOW TABLES IN Taxi.silver"))

# COMMAND ----------

df = spark.sql("""
SELECT *
FROM Taxi.silver.yellow_taxi
""")

display(df)