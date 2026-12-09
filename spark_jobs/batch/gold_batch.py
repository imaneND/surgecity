"""GOLD batch (rôle B) : demande 15 min, cube Spark SQL, features ML, KPI réservations."""

import argparse
import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from surgecity.config import TRAIN_CUTOFF, path
from surgecity.gold_logic import add_tension_label, build_features, demand_by_slot, densify
from surgecity.spark_session import get_spark

HERE = os.path.dirname(os.path.abspath(__file__))


def overwrite(df, layer: str, table: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path(layer, table))


def main(cutoff: str) -> None:
    spark = get_spark("gold-batch")
    read = lambda layer, t: spark.read.format("delta").load(path(layer, t))  # noqa: E731

    trips, zones = read("silver", "trips_batch"), read("silver", "zones")
    weather, calendar = read("silver", "weather"), read("silver", "calendar")

    # 1. Demande par zone et créneau 15 min (même fonction que le chemin speed)
    demand = demand_by_slot(trips).cache()
    overwrite(demand, "gold", "demand_batch")
    bounds = demand.agg(F.min("slot_start").alias("lo"), F.max("slot_start").alias("hi")).collect()[0]

    # 2. Features ML : grille dense + lags + météo + calendrier + label de tension
    dense = densify(demand, zones, str(bounds["lo"]), str(bounds["hi"]))
    feat = add_tension_label(build_features(dense, weather, calendar), cutoff)
    overwrite(feat, "gold", "features")

    # 3. Cube analytique (Spark SQL)
    demand.createOrReplaceTempView("demand")
    zones.createOrReplaceTempView("zones")
    weather.createOrReplaceTempView("weather")
    with open(os.path.join(HERE, "cube_demand.sql")) as f:
        overwrite(spark.sql(f.read()), "gold", "cube_demand")

    # 4. KPI réservations issus du CDC (si le chemin speed a déjà alimenté Silver)
    if DeltaTable.isDeltaTable(spark, path("silver", "bookings")):
        bk = read("silver", "bookings")
        kpi = (
            bk.groupBy(F.col("pickup_zone").alias("zone"), F.date_trunc("hour", "requested_at").alias("hour_ts"))
            .agg(
                F.count("*").alias("bookings"),
                F.sum((F.col("status") == "cancelled").cast("int")).alias("cancelled"),
                F.avg("surge_multiplier").alias("avg_surge"),
            )
            .withColumn("cancel_rate", F.round(F.col("cancelled") / F.col("bookings"), 4))
        )
        overwrite(kpi, "gold", "booking_kpis")
    print("[gold] demand_batch, features, cube_demand OK")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoff", default=TRAIN_CUTOFF)
    main(ap.parse_args().cutoff)
