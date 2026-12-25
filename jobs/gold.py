# Databricks notebook source
import os
import sys

# The bundle deploys jobs/ and src/ side by side, so make src/ importable.
sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F

from uber_pipeline import transforms as t

# COMMAND ----------

dbutils.widgets.text("schema", "workspace.uber_dev")
schema = dbutils.widgets.get("schema")


def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{schema}.{name}")


# COMMAND ----------

pickups = spark.table(f"{schema}.silver_pickups")
save(t.build_hourly(pickups, spark.table(f"{schema}.silver_conditions")), "gold_hourly_demand")

hourly = spark.table(f"{schema}.gold_hourly_demand")
save(t.build_daily(hourly), "gold_daily_borough")
save(t.build_hour_profile(hourly), "gold_hour_profile")

# COMMAND ----------

expected = pickups.agg(F.sum("pickups")).first()[0]
for name, column in [("gold_hourly_demand", "pickups"), ("gold_daily_borough", "total_pickups")]:
    actual = spark.table(f"{schema}.{name}").agg(F.sum(column)).first()[0]
    print(f"{name}: {actual:,} pickups")
    if actual != expected:
        raise ValueError(f"{name} has {actual} pickups but silver has {expected}")
