# Databricks notebook source
import os
import sys

# The bundle deploys jobs/ and src/ side by side, so make src/ importable.
sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from uber_pipeline.transforms import RAW_COLUMNS

# COMMAND ----------

dbutils.widgets.text("schema", "workspace.uber_dev")
dbutils.widgets.text("raw_path", "/Volumes/workspace/uber/raw/")
schema = dbutils.widgets.get("schema")
raw_path = dbutils.widgets.get("raw_path")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

raw_schema = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS])
bronze = (
    spark.read.option("header", True)
    .schema(raw_schema)
    .csv(raw_path)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)
bronze.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{schema}.bronze_pickups")

rows = spark.table(f"{schema}.bronze_pickups").count()
print(f"bronze_pickups: {rows:,} rows")
if rows == 0:
    raise ValueError(f"No rows found in {raw_path}")
