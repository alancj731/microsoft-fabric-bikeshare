import pytest
from pyspark.sql import SparkSession

# Citi Bike trip columns as they land in bronze (all strings).
TRIP_COLS = ["ride_id", "rideable_type", "started_at", "ended_at",
             "start_station_name", "start_station_id", "end_station_name", "end_station_id",
             "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"]


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("bikeshare-tests")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def trip(**overrides):
    """A valid bronze trip row (15 min, Midtown → Chelsea); override any column by name."""
    row = {
        "ride_id": "R1", "rideable_type": "classic_bike",
        "started_at": "2026-04-01 08:00:00.000", "ended_at": "2026-04-01 08:15:00.000",
        "start_station_name": "W 52 St & 11 Ave", "start_station_id": "6926.01",
        "end_station_name": "W 21 St & 6 Ave", "end_station_id": "6140.05",
        "start_lat": "40.767272", "start_lng": "-73.993929",
        "end_lat": "40.741740", "end_lng": "-73.994156",
        "member_casual": "member",
    }
    row.update(overrides)
    return row


@pytest.fixture
def trips_df(spark):
    """Build a bronze-shaped DataFrame from trip() dicts: trips_df(trip(), trip(ride_id="R2"))."""
    def make(*rows):
        return spark.createDataFrame([tuple(r[c] for c in TRIP_COLS) for r in rows],
                                     ", ".join(f"{c} string" for c in TRIP_COLS))
    return make
