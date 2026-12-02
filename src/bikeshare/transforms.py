from pyspark.sql import DataFrame, functions as F

def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return 2 * r * F.asin(F.sqrt(a))

def clean_trips(df: DataFrame) -> DataFrame:
    return (df
        .withColumn("started_at", F.to_timestamp("started_at"))
        .withColumn("ended_at", F.to_timestamp("ended_at"))
        .withColumn("start_lat", F.col("start_lat").cast("double"))
        .withColumn("start_lng", F.col("start_lng").cast("double"))
        .withColumn("end_lat", F.col("end_lat").cast("double"))
        .withColumn("end_lng", F.col("end_lng").cast("double"))
        .withColumn("duration_min",
                    (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60.0)
        .withColumn("distance_km",
                    haversine_km(F.col("start_lat"), F.col("start_lng"),
                                 F.col("end_lat"), F.col("end_lng")))
        .withColumn("trip_date", F.to_date("started_at"))
        .dropDuplicates(["ride_id"]))