from datetime import datetime

import pytest
from pyspark.sql import functions as F

from uber_pipeline import transforms as t

DEFAULTS = {
    "pickup_dt": "27-03-2015 23:00", "borough": "Queens", "pickups": "10", "spd": "5",
    "vsb": "10", "temp": "44", "dewp": "28", "slp": "1007", "pcp01": "0", "pcp06": "0",
    "pcp24": "0", "sd": "0", "hday": "N", "_source_file": "f.csv", "_ingested_at": "2024-01-01",
}
SCHEMA = ", ".join(f"{c} string" for c in DEFAULTS)


@pytest.fixture
def bronze(spark):
    """Build bronze rows, giving only the values a test cares about."""

    def make(*rows):
        return spark.createDataFrame([tuple({**DEFAULTS, **r}.values()) for r in rows], SCHEMA)

    return make


def test_dates_are_read_day_first(bronze):
    row = t.to_typed(bronze({"pickup_dt": "02-03-2015 14:00"})).first()
    assert row.pickup_ts == datetime(2015, 3, 2, 14, 0)


@pytest.mark.parametrize("raw", ["NA", "", " ", None])
def test_missing_borough_becomes_unknown(bronze, raw):
    assert t.to_typed(bronze({"borough": raw})).first().borough == "Unknown"


def test_bad_rows_are_quarantined_and_none_are_lost(bronze):
    df = bronze({}, {"pickup_dt": "nope"}, {"pickups": "abc"}, {"pickups": "-1"}, {"pickups": None})
    valid, quarantine = t.split_valid(t.to_typed(df))
    assert valid.count() == 1
    assert quarantine.count() == 4


def test_deduplicate_keeps_the_latest_row(bronze):
    df = bronze(
        {"pickups": "10", "_ingested_at": "2024-01-01"},
        {"pickups": "99", "_ingested_at": "2024-01-02"},
    )
    rows = t.deduplicate(t.to_typed(df)).collect()
    assert [r.pickups for r in rows] == [99]


def test_blank_temperature_is_filled_from_the_same_hour(bronze):
    df = t.to_typed(bronze({"borough": "Brooklyn", "temp": None}, {"borough": "Bronx", "temp": "30"}))
    assert t.count_condition_conflicts(df) == 0
    assert [r.temp_f for r in t.build_conditions(df).collect()] == [30.0]


def test_conflicting_weather_is_detected(bronze):
    df = t.to_typed(bronze({"borough": "Bronx", "temp": "30"}, {"borough": "Queens", "temp": "31"}))
    assert t.count_condition_conflicts(df) == 1


def test_gold_keeps_the_total_and_flags_weekends(bronze):
    df = t.to_typed(bronze(
        {"pickup_dt": "27-03-2015 23:00", "pickups": "5"},                  # Friday
        {"pickup_dt": "28-03-2015 00:00", "pickups": "7", "pcp01": "0.1"},  # Saturday
    ))
    hourly = t.build_hourly(df.select("pickup_ts", "borough", "pickups"), t.build_conditions(df))
    rows = hourly.orderBy("pickup_ts").collect()
    assert [(r.is_weekend, r.is_raining) for r in rows] == [(False, False), (True, True)]
    assert t.build_daily(hourly).agg(F.sum("total_pickups")).first()[0] == 12


def test_same_day_last_week(bronze):
    df = t.to_typed(bronze(*[
        {"pickup_dt": f"{day:02d}-01-2015 10:00", "pickups": str(day)} for day in range(1, 9)
    ]))
    hourly = t.build_hourly(df.select("pickup_ts", "borough", "pickups"), t.build_conditions(df))
    last = t.build_daily(hourly).orderBy(F.col("pickup_date").desc()).first()
    assert last.same_day_last_week == 1
    assert last.avg_7d == 5.0  # average of 2..8
