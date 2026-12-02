import datetime as dt
import math

import pytest
from pyspark.sql import functions as F

from bikeshare.transforms import clean_trips, haversine_km
from conftest import trip


def _haversine(spark, lat1, lon1, lat2, lon2):
    df = spark.createDataFrame([(lat1, lon1, lat2, lon2)], "a double, b double, c double, d double")
    return df.select(haversine_km(F.col("a"), F.col("b"), F.col("c"), F.col("d"))).first()[0]


def test_haversine_one_degree_of_latitude(spark):
    # Along a meridian, 1° = R * π / 180 with R = 6371 km.
    assert _haversine(spark, 0.0, 0.0, 1.0, 0.0) == pytest.approx(6371 * math.pi / 180, rel=1e-9)


def test_haversine_same_point_is_zero(spark):
    assert _haversine(spark, 40.7128, -74.0060, 40.7128, -74.0060) == pytest.approx(0.0, abs=1e-9)


def test_haversine_known_nyc_pair(spark):
    # Midtown (W 52 St & 11 Ave) → Chelsea (W 21 St & 6 Ave): about 2.84 km straight line.
    assert _haversine(spark, 40.767272, -73.993929, 40.741740, -73.994156) == pytest.approx(2.84, abs=0.01)


def test_clean_trips_types_and_derived_columns(trips_df):
    out = clean_trips(trips_df(trip()))
    row = out.first()

    types = dict(out.dtypes)
    assert types["started_at"] == types["ended_at"] == "timestamp"
    assert all(types[c] == "double" for c in ["start_lat", "start_lng", "end_lat", "end_lng"])
    # Format inside Spark: collect() would shift timestamps into the test machine's time zone.
    fmt = out.select(F.date_format("started_at", "yyyy-MM-dd HH:mm").alias("s"),
                     F.date_format("ended_at", "yyyy-MM-dd HH:mm").alias("e")).first()
    assert (fmt.s, fmt.e) == ("2026-04-01 08:00", "2026-04-01 08:15")
    assert row.duration_min == pytest.approx(15.0)
    assert row.distance_km == pytest.approx(2.84, abs=0.01)
    assert row.trip_date == dt.date(2026, 4, 1)


def test_clean_trips_removes_duplicate_ride_id(trips_df):
    df = trips_df(trip(ride_id="R1"), trip(ride_id="R1"), trip(ride_id="R2"))
    out = clean_trips(df)

    assert out.count() == 2
    assert sorted(r.ride_id for r in out.select("ride_id").collect()) == ["R1", "R2"]


def test_clean_trips_unparseable_time_becomes_null(trips_df):
    row = clean_trips(trips_df(trip(ended_at="not a time"))).first()

    assert row.ended_at is None
    assert row.duration_min is None
