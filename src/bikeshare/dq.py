from pyspark.sql import DataFrame, functions as F

TRIP_RULES = {
    "ride_id_not_null":        "ride_id IS NOT NULL",
    "times_not_null":          "started_at IS NOT NULL AND ended_at IS NOT NULL",
    "positive_duration":       "duration_min > 0",
    "duration_under_24h":      "duration_min < 1440",
    "start_station_present":   "start_station_id IS NOT NULL",
    "coords_in_nyc_bbox":      "start_lat BETWEEN 40.4 AND 41.0 AND start_lng BETWEEN -74.3 AND -73.6",
}

def apply_rules(df: DataFrame, rules: dict):
    """Returns (valid_df, quarantine_df). Quarantine rows carry the list of failed rules.

    A rule that evaluates to NULL (e.g. a comparison on a NULL column) counts as failed."""
    checks = [F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name))
              for name, expr in rules.items()]
    flagged = df.withColumn("_failed_rules", F.array_compact(F.array(*checks)))
    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    bad = flagged.filter(F.size("_failed_rules") > 0)
    return valid, bad