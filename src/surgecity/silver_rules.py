"""Règles Silver (rôle A) : typage, contrôles métier, motif de rejet.

Fonction PARTAGÉE par le chemin batch et le chemin speed : c'est la réponse au risque
Lambda "dupliquer la logique métier dans deux codes".
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MAX_TRIP_MINUTES = 360
MAX_TRIP_MILES = 100.0
MIN_PICKUP_DATE = "2019-01-01"


def type_trips(df: DataFrame) -> DataFrame:
    """Renomme (snake_case), type et calcule trip_id déterministe + durée."""
    extras = [c for c in ("ingested_at", "source") if c in df.columns]
    t = (
        df.select(
            *extras,
            F.col("VendorID").cast("int").alias("vendor_id"),
            F.to_timestamp("tpep_pickup_datetime").alias("pickup_ts"),
            F.to_timestamp("tpep_dropoff_datetime").alias("dropoff_ts"),
            F.col("passenger_count").cast("int").alias("passenger_count"),
            F.col("trip_distance").cast("double").alias("trip_distance"),
            F.col("PULocationID").cast("int").alias("pu_zone"),
            F.col("DOLocationID").cast("int").alias("do_zone"),
            F.col("payment_type").cast("int").alias("payment_type"),
            F.col("fare_amount").cast("double").alias("fare_amount"),
            F.col("tip_amount").cast("double").alias("tip_amount"),
            F.col("total_amount").cast("double").alias("total_amount"),
        )
        .withColumn(
            "trip_minutes",
            (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0,
        )
        .withColumn(
            "trip_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("vendor_id"),
                    F.col("pickup_ts").cast("string"),
                    F.col("dropoff_ts").cast("string"),
                    F.col("pu_zone"),
                    F.col("do_zone"),
                    F.col("trip_distance"),
                    F.col("total_amount"),
                ),
                256,
            ),
        )
        .withColumn("pickup_date", F.to_date("pickup_ts"))
    )
    return t


def with_reject_reason(df: DataFrame) -> DataFrame:
    """Ajoute reject_reason (NULL = ligne valide). Ordre = priorité du motif."""
    return df.withColumn(
        "reject_reason",
        F.when(F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(), "timestamp_null")
        .when(F.col("pickup_ts") < F.lit(MIN_PICKUP_DATE).cast("timestamp"), "pickup_too_old")
        .when(F.col("pickup_ts") > F.current_timestamp() + F.expr("INTERVAL 1 DAY"), "pickup_future")
        .when(F.col("trip_minutes") <= 0, "duration_not_positive")
        .when(F.col("trip_minutes") > MAX_TRIP_MINUTES, "duration_too_long")
        .when(F.col("trip_distance").isNull() | (F.col("trip_distance") < 0), "distance_invalid")
        .when(F.col("trip_distance") > MAX_TRIP_MILES, "distance_too_long")
        .when(~F.col("pu_zone").between(1, 263), "pickup_zone_invalid")
        .when(F.col("fare_amount").isNull() | (F.col("fare_amount") < 0), "fare_invalid")
        .otherwise(F.lit(None).cast("string")),
    )


def split_valid_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valides, rejets) à partir d'un DataFrame de colonnes TLC brutes."""
    typed = with_reject_reason(type_trips(df))
    valid = typed.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    invalid = typed.filter(F.col("reject_reason").isNotNull())
    return valid, invalid
