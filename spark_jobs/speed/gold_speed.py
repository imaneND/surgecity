"""CHEMIN SPEED, couche GOLD (rôle B) : agrégats 15 min recalculés à chaque micro-lot.

Idempotent : on recalcule les créneaux touchés depuis Silver puis on MERGE (upsert),
donc un rejeu ou un redémarrage ne double jamais un compteur.
"""

import time
from datetime import timedelta

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from surgecity import serving
from surgecity.config import path
from surgecity.gold_logic import demand_by_slot
from surgecity.speed_common import TRIGGER, ckpt


def _floor15(ts):
    return ts.replace(minute=(ts.minute // 15) * 15, second=0, microsecond=0)


def process_gold(batch_df: DataFrame, batch_id: int) -> None:
    b = batch_df.agg(F.min("pickup_ts").alias("lo"), F.max("pickup_ts").alias("hi")).collect()[0]
    if b["lo"] is None:
        return
    spark = batch_df.sparkSession
    lo, hi = _floor15(b["lo"]), _floor15(b["hi"]) + timedelta(minutes=15)
    silver = (
        spark.read.format("delta")
        .load(path("silver", "trips_speed"))
        .filter((F.col("pickup_ts") >= F.lit(lo)) & (F.col("pickup_ts") < F.lit(hi)))
    )
    agg = demand_by_slot(silver).withColumn("processed_at", F.current_timestamp()).cache()
    target = path("gold", "demand_speed")
    if not DeltaTable.isDeltaTable(spark, target):
        agg.limit(0).write.format("delta").save(target)
    (
        DeltaTable.forPath(spark, target)
        .alias("t")
        .merge(agg.alias("s"), "t.zone = s.zone AND t.slot_start = s.slot_start")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    rows = [
        (r["zone"], r["slot_start"], r["demand"], r["avg_fare"])
        for r in agg.select("zone", "slot_start", "demand", "avg_fare").collect()
    ]
    serving.upsert("demand_realtime", ["zone", "slot_start", "demand", "avg_fare"], ["zone", "slot_start"], rows)
    agg.unpersist()


def start_gold_speed(spark):
    silver = path("silver", "trips_speed")
    while not DeltaTable.isDeltaTable(spark, silver):  # créée au premier lot Silver
        print("[gold-speed] en attente de la table Silver (aucun message reçu pour l'instant)...")
        time.sleep(5)
    return (
        spark.readStream.format("delta")
        .load(path("silver", "trips_speed"))
        .writeStream.foreachBatch(process_gold)
        .option("checkpointLocation", ckpt("gold_speed"))
        .trigger(processingTime=TRIGGER)
        .start()
    )
