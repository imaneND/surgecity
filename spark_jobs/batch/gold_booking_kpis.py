"""GOLD du chemin CDC : KPI de réservations par zone et par heure (Silver bookings -> Gold booking_kpis).

Version légère de la dernière étape de gold_batch.py : quelques secondes au lieu de recalculer
toutes les features.  Usage : submit.sh /opt/surgecity/spark_jobs/batch/gold_booking_kpis.py
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from surgecity.config import path
from surgecity.spark_session import get_spark


def booking_kpis(bk: DataFrame) -> DataFrame:
    return (
        bk.groupBy(F.col("pickup_zone").alias("zone"), F.date_trunc("hour", "requested_at").alias("hour_ts"))
        .agg(
            F.count("*").alias("bookings"),
            F.sum((F.col("status") == "cancelled").cast("int")).alias("cancelled"),
            F.avg("surge_multiplier").alias("avg_surge"),
        )
        .withColumn("cancel_rate", F.round(F.col("cancelled") / F.col("bookings"), 4))
    )


def main() -> None:
    spark = get_spark("gold-booking-kpis")
    bk = spark.read.format("delta").load(path("silver", "bookings"))
    out = booking_kpis(bk)
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("gold", "booking_kpis"))
    print(f"[gold] booking_kpis : {out.count()} lignes")


if __name__ == "__main__":
    main()
