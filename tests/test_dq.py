from bikeshare.dq import TRIP_RULES, apply_rules
from bikeshare.transforms import clean_trips
from conftest import trip


def _split(trips_df, *rows):
    valid, bad = apply_rules(clean_trips(trips_df(*rows)), TRIP_RULES)
    return valid, {r.ride_id: set(r._failed_rules) for r in bad.select("ride_id", "_failed_rules").collect()}


def test_valid_trip_passes_and_has_no_rule_column(trips_df):
    valid, bad = _split(trips_df, trip())

    assert valid.count() == 1
    assert bad == {}
    assert "_failed_rules" not in valid.columns


def test_negative_duration_is_quarantined(trips_df):
    valid, bad = _split(trips_df, trip(ended_at="2026-04-01 07:50:00.000"))

    assert valid.count() == 0
    assert bad == {"R1": {"positive_duration"}}


def test_trip_over_24h_is_quarantined(trips_df):
    _, bad = _split(trips_df, trip(ended_at="2026-04-02 09:00:00.000"))

    assert bad == {"R1": {"duration_under_24h"}}


def test_missing_start_station_is_quarantined(trips_df):
    _, bad = _split(trips_df, trip(start_station_id=None))

    assert bad == {"R1": {"start_station_present"}}


def test_coordinates_outside_nyc_are_quarantined(trips_df):
    _, bad = _split(trips_df, trip(start_lat="34.0522", start_lng="-118.2437"))  # Los Angeles

    assert bad == {"R1": {"coords_in_nyc_bbox"}}


def test_null_coordinates_are_quarantined(trips_df):
    # A NULL comparison is NULL, not false. The rule must still count as failed.
    _, bad = _split(trips_df, trip(start_lat=None, start_lng=None))

    assert bad == {"R1": {"coords_in_nyc_bbox"}}


def test_missing_time_fails_times_rule(trips_df):
    _, bad = _split(trips_df, trip(ended_at=None))

    assert "times_not_null" in bad["R1"]


def test_all_failed_rules_are_listed(trips_df):
    _, bad = _split(trips_df, trip(ended_at="2026-04-01 07:50:00.000", start_station_id=None))

    assert bad == {"R1": {"positive_duration", "start_station_present"}}


def test_mixed_batch_is_split(trips_df):
    valid, bad = _split(trips_df, trip(ride_id="ok"), trip(ride_id="bad", start_station_id=None))

    assert [r.ride_id for r in valid.select("ride_id").collect()] == ["ok"]
    assert set(bad) == {"bad"}
