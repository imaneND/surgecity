"""GOLD : RÉCONCILIATION Lambda (rôle B). Fusionne batch + speed en une table de service.

Règle : le batch fait foi sur tout ce qu'il couvre ; le speed complète au-delà du dernier
créneau batch. Sur la zone de recouvrement, on mesure l'écart batch/speed (preuve de
cohérence : il doit être nul puisque la logique métier est partagée).
"""

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from surgecity import serving
from surgecity.config import path
from surgecity.spark_session import get_spark


def main() -> None:
    spark = get_spark("gold-serving")
    batch = spark.read.format("delta").load(path("gold", "demand_batch")).select("zone", "slot_start", "demand")
    has_speed = DeltaTable.isDeltaTable(spark, path("gold", "demand_speed"))
    last_batch = batch.agg(F.max("slot_start")).collect()[0][0]

    out = batch.withColumn("origin", F.lit("batch"))
    if has_speed:
        speed = spark.read.format("delta").load(path("gold", "demand_speed")).select("zone", "slot_start", "demand")
        out = out.unionByName(
            speed.filter(F.col("slot_start") > F.lit(last_batch)).withColumn("origin", F.lit("speed"))
        )
        # Contrôle de cohérence sur le recouvrement batch / speed
        both = batch.alias("b").join(speed.alias("s"), ["zone", "slot_start"])
        n = both.count()
        diff = both.agg(F.avg(F.abs(F.col("b.demand") - F.col("s.demand")))).collect()[0][0] if n else None
        print(f"[reconciliation] créneaux communs={n} écart absolu moyen={diff}")
        serving.insert(
            "reconciliation_metrics",
            ["overlap_slots", "mean_abs_diff"],
            [(n, float(diff) if diff is not None else None)],
        )
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("gold", "demand_serving"))
    print("[gold] demand_serving OK (batch + speed)")


if __name__ == "__main__":
    main()
