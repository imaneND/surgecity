"""SILVER batch (rôle A) : nettoyage + contrôle Great Expectations + quarantaine.

Entrée de couche : le lot est d'abord validé par GX (résultat journalisé), puis les
lignes invalides partent en quarantaine avec leur motif de rejet.
"""

import argparse

from pyspark.sql import functions as F

from surgecity import serving
from surgecity.config import path
from surgecity.quality import trips_suite, validate
from surgecity.silver_rules import type_trips, with_reject_reason
from surgecity.spark_session import get_spark


def silver_trips(spark, start: str, end: str) -> None:
    bronze = (
        spark.read.format("delta")
        .load(path("bronze", "tlc_trips_batch"))
        .filter(F.col("source_month").between(start, end))
    )
    typed = with_reject_reason(type_trips(bronze)).cache()
    total = typed.count()

    gate = validate(typed, trips_suite())  # contrôle GX à l'entrée de Silver
    invalid = typed.filter(F.col("reject_reason").isNotNull())
    rejected = invalid.count()
    print(f"[silver] GX success={gate.success} ({gate.success_pct:.1f} %) rejets={rejected}/{total}")
    serving.log_quality("batch", "trips", 0, total, rejected, gate.success, gate.success_pct)

    valid = (
        typed.filter(F.col("reject_reason").isNull())
        .drop("reject_reason")
        .dropDuplicates(["trip_id"])
        .withColumn("source", F.lit("batch"))
    )
    valid.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("pickup_date").save(
        path("silver", "trips_batch")
    )
    invalid.withColumn("source", F.lit("batch")).withColumn("quarantined_at", F.current_timestamp()).write.format(
        "delta"
    ).mode("overwrite").option("overwriteSchema", "true").save(path("quarantine", "trips_batch"))
    typed.unpersist()


def silver_reference(spark) -> None:
    zones = (
        spark.read.format("delta")
        .load(path("bronze", "zones"))
        .select(
            F.col("LocationID").cast("int").alias("zone"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone_name"),
            F.col("service_zone"),
        )
        .filter(F.col("zone").between(1, 263))
        .dropDuplicates(["zone"])
    )
    zones.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("silver", "zones"))

    weather = (
        spark.read.format("delta")
        .load(path("bronze", "weather"))
        .select(
            F.to_timestamp("time").alias("hour_ts"),
            F.col("temperature_2m").cast("double"),
            F.col("precipitation").cast("double"),
            F.col("wind_speed_10m").cast("double"),
        )
        .dropna(subset=["hour_ts"])
        .dropDuplicates(["hour_ts"])
    )
    weather.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("silver", "weather"))

    cal = (
        spark.read.format("delta")
        .load(path("bronze", "calendar"))
        .select(F.to_date("date").alias("slot_date"), F.col("is_holiday").cast("int"))
        .dropDuplicates(["slot_date"])
    )
    cal.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("silver", "calendar"))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, help="mois début, ex. 2025-01")
    ap.add_argument("--end", required=True, help="mois fin, ex. 2025-10")
    a = ap.parse_args()
    spark = get_spark("silver-batch")
    silver_reference(spark)
    silver_trips(spark, a.start, a.end)
