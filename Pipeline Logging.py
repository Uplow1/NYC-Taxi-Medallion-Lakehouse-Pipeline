# Databricks notebook source
from pyspark.sql import functions as F

log_table = "Taxi.gold.pipeline_logs"

spark.table(log_table).printSchema()

display(spark.table(log_table).limit(5))

# COMMAND ----------

from datetime import datetime
import uuid

def log_pipeline(task_name, status, message):

    log_data = [(
        "Yellow_Taxi_ETL",
        task_name,
        status,
        str(uuid.uuid4()),
        message,
        datetime.now()
    )]

    columns = [
        "pipeline_name",
        "task_name",
        "status",
        "run_id",
        "message",
        "run_timestamp"
    ]

    log_df = spark.createDataFrame(log_data, columns)

    log_df.write.format("delta") \
        .mode("append") \
        .saveAsTable(log_table)

    print(f"{task_name}: {status} logged successfully")

# COMMAND ----------

log_pipeline(
    "Gold_Aggregation",
    "SUCCESS",
    "Daily and zone revenue summaries completed"
)

# COMMAND ----------

log_pipeline(
    "Data_Quality",
    "FAILED",
    "Simulated data quality failure"
)

# COMMAND ----------

logs_df = spark.table(log_table)

display(
    logs_df.orderBy(
        F.col("run_timestamp").desc()
    )
)

# COMMAND ----------

display(
    logs_df.groupBy("status")
    .count()
)