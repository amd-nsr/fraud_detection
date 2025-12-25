"""
Key logic:
distance_between(current_tx, previous_tx) / time_difference > max_speed → flag

User transacts in Cairo → London within 30 minutes → suspicious
"""

from pyspark.sql.window import Window
from pyspark.sql.functions import lag, udf, col, when
from pyspark.sql.types import DoubleType

from utils.helpers import haversine_distance



def attatch_previous_location_data(df):
    user_window = Window.partitionBy("user_id").orderBy("transaction_ts")
    return (
        df
        .withColumn("prev_lat", lag("lat").over(user_window))
        .withColumn("prev_lon", lag("lon").over(user_window))
        .withColumn("prev_ts", lag("transaction_ts").over(user_window))
    )


def attatch_distance(df):
    haversine_distance_udf = udf(haversine_distance, DoubleType())
    return (
        df
        .withColumn(
            "distance_km",
            haversine_distance_udf(
                df.lat,
                df.lon,
                df.prev_lat,
                df.prev_lon
            )
        )
    )

def attatch_time_difference(df):
    return (
        df
        .withColumn(
            "time_diff_hours",
            (col("transaction_ts").cast("long") - col("prev_ts").cast("long")) / 3600.0
        )
    )


def attatch_speed(df):
    return (
        df.withColumn(
            "speed_kms",
            col("distance_km") / col("time_diff_hours")
        )
    )

def flag_suspicious_transactions(df, max_speed_kmh=600):
    return (
        df
        .withColumn(
            "geo_rsik_score",
            when((col("speed_kms") > max_speed_kmh & col("prev_ts").isNotNull()), 50).otherwise(0)
        )
        .withColumn(
            "is_geo_fraud",
            col("geo_rsik_score") > 0
        )
    )


def run_fraud_geo_detection(df):
    df = attatch_previous_location_data(df)
    df = attatch_distance(df)
    df = attatch_time_difference(df)
    df = attatch_speed(df)
    df = flag_suspicious_transactions(df)
    return df
