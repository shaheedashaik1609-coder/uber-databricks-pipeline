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

bronze = spark.table(f"{schema}.bronze_pickups")
valid, quarantine = t.split_valid(t.to_typed(bronze))
clean = t.deduplicate(valid)

conflicts = t.count_condition_conflicts(clean)
if conflicts:
    raise ValueError(f"{conflicts} hours have conflicting weather or holiday values")

save(quarantine, "quarantine_pickups")
save(t.build_conditions(clean), "silver_conditions")
save(clean.select("pickup_ts", "borough", "pickups", "_source_file", "_ingested_at"), "silver_pickups")

# COMMAND ----------

pickups = spark.table(f"{schema}.silver_pickups")
missing_temp = spark.table(f"{schema}.silver_conditions").filter("temp_f IS NULL").count()
total, bad = bronze.count(), spark.table(f"{schema}.quarantine_pickups").count()
print(f"silver_pickups: {pickups.count():,} rows, quarantined: {bad:,}, hours without temperature: {missing_temp:,}")

if bad > 0.01 * total:
    raise ValueError(f"{bad:,} of {total:,} rows were quarantined, above the 1% limit")
if missing_temp:
    raise ValueError(f"{missing_temp:,} hours have no temperature")
if pickups.agg(F.sum("pickups")).first()[0] is None:
    raise ValueError("silver_pickups is empty")
