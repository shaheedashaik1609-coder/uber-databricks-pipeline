"""Pure DataFrame-in, DataFrame-out functions.

Nothing here reads or writes a table, so every function can be unit tested
on a laptop, in Docker or in CI, without a Databricks workspace.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

RAW_COLUMNS = [
    "pickup_dt", "borough", "pickups", "spd", "vsb", "temp", "dewp",
    "slp", "pcp01", "pcp06", "pcp24", "sd", "hday",
]

CONDITION_COLUMNS = [
    "temp_f", "wind_speed", "visibility", "dew_point_f", "sea_level_pressure",
    "precip_1h", "precip_6h", "precip_24h", "snow_depth", "is_holiday",
]


def to_typed(bronze: DataFrame) -> DataFrame:
    """Rename and type the raw strings. Unconvertible values become null."""

    def num(name: str, dtype: str = "double"):
        return F.col(name).try_cast(dtype)

    borough = F.trim("borough")
    return bronze.select(
        F.try_to_timestamp("pickup_dt", F.lit("dd-MM-yyyy HH:mm")).alias("pickup_ts"),
        F.when(borough.isNull() | borough.isin("", "NA"), "Unknown")
        .otherwise(borough)
        .alias("borough"),
        num("pickups", "int").alias("pickups"),
        num("spd").alias("wind_speed"),
        num("vsb").alias("visibility"),
        num("temp").alias("temp_f"),
        num("dewp").alias("dew_point_f"),
        num("slp").alias("sea_level_pressure"),
        num("pcp01").alias("precip_1h"),
        num("pcp06").alias("precip_6h"),
        num("pcp24").alias("precip_24h"),
        num("sd").alias("snow_depth"),
        (F.col("hday") == "Y").alias("is_holiday"),
        "_source_file",
        "_ingested_at",
    )


def split_valid(typed: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid, quarantine). Every input row lands in exactly one."""
    ok = F.coalesce(
        F.col("pickup_ts").isNotNull() & (F.col("pickups") >= 0), F.lit(False)
    )
    return typed.filter(ok), typed.filter(~ok)


def deduplicate(valid: DataFrame) -> DataFrame:
    """Keep the most recently ingested row for each hour and borough."""
    key = Window.partitionBy("pickup_ts", "borough").orderBy(F.col("_ingested_at").desc())
    return valid.withColumn("rn", F.row_number().over(key)).filter("rn = 1").drop("rn")


def count_condition_conflicts(df: DataFrame) -> int:
    """Count hours whose rows disagree about the weather or the holiday flag."""
    distinct = [F.countDistinct(c).alias(c) for c in CONDITION_COLUMNS]
    any_conflict = " OR ".join(f"{c} > 1" for c in CONDITION_COLUMNS)
    return df.groupBy("pickup_ts").agg(*distinct).filter(any_conflict).count()


def build_conditions(df: DataFrame) -> DataFrame:
    """One row per hour. max() ignores nulls, so it fills Brooklyn's blank temps."""
    return df.groupBy("pickup_ts").agg(*[F.max(c).alias(c) for c in CONDITION_COLUMNS])


def build_hourly(pickups: DataFrame, conditions: DataFrame) -> DataFrame:
    """Join demand to conditions and add calendar columns."""
    return (
        pickups.join(F.broadcast(conditions), "pickup_ts", "inner")
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("day_name", F.date_format("pickup_ts", "E"))
        .withColumn("is_weekend", F.dayofweek("pickup_ts").isin(1, 7))
        .withColumn("is_raining", F.col("precip_1h") > 0)
        .drop("_source_file", "_ingested_at")
    )


def build_daily(hourly: DataFrame) -> DataFrame:
    """Daily totals per borough with a 7-day average and last week's value."""
    by_day = Window.partitionBy("borough").orderBy("pickup_date")
    return (
        hourly.groupBy("borough", "pickup_date")
        .agg(
            F.sum("pickups").alias("total_pickups"),
            F.count("*").alias("hours_reported"),
            F.round(F.avg("temp_f"), 1).alias("avg_temp_f"),
            F.max("is_holiday").alias("is_holiday"),
        )
        .withColumn("avg_7d", F.round(F.avg("total_pickups").over(by_day.rowsBetween(-6, 0)), 1))
        .withColumn("same_day_last_week", F.lag("total_pickups", 7).over(by_day))
    )


def build_hour_profile(hourly: DataFrame) -> DataFrame:
    """Average pickups by borough, weekday or weekend, and hour of day."""
    return hourly.groupBy("borough", "is_weekend", "pickup_hour").agg(
        F.round(F.avg("pickups"), 1).alias("avg_pickups")
    )
