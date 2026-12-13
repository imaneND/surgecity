from pyspark.sql import functions as F

from surgecity.config import path
from surgecity.quality import trips_suite, validate
from surgecity.silver_rules import type_trips, with_reject_reason
from surgecity.spark_session import get_spark

spark = get_spark("Diagnose-GX")

try:
    bronze = (
        spark.read.format("delta")
        .load(path("bronze", "tlc_trips_batch"))
        .filter(F.col("source_month").between("2025-01", "2025-10"))
    )

    typed = with_reject_reason(type_trips(bronze)).cache()
    total = typed.count()

    print(f"[DIAG] Lignes Bronze typées : {total}")
    fare_stats = typed.agg(
        F.count("*").alias("total"),
        F.sum(F.when(F.col("fare_amount").isNull(), 1).otherwise(0)).alias("nulls"),
        F.sum(F.when(F.col("fare_amount") < 0, 1).otherwise(0)).alias("negatives"),
        F.sum(F.when(F.col("fare_amount") == 0, 1).otherwise(0)).alias("zeros"),
        F.sum(F.when(F.col("fare_amount") > 0, 1).otherwise(0)).alias("positives"),
    )

    fare_stats.show(truncate=False)

    gate = validate(typed, trips_suite(), total=total)

    print(
        f"[DIAG] GX success={gate.success}, "
        f"attentes={gate.passed}/{gate.evaluated}, "
        f"success_pct={gate.success_pct:.2f}%"
    )

    typed.unpersist()

finally:
    spark.stop()
