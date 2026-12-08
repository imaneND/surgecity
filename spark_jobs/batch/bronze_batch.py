"""BRONZE batch (rôle A) : fichiers TLC Parquet + référentiels -> Delta, sans perte.

Usage : bronze_batch.py --start 2025-01 --end 2025-10
Idempotent : chaque mois est écrit avec replaceWhere (relancer ne duplique rien).
"""

import argparse
import os

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from surgecity.config import path
from surgecity.schemas import TLC_COLUMNS, TRIP_JSON_SCHEMA
from surgecity.spark_session import get_spark

DATA = os.getenv("DATA_DIR", "/opt/surgecity/data/raw")


def months(start: str, end: str) -> list[str]:
    return [p.strftime("%Y-%m") for p in pd.period_range(start, end, freq="M")]


def load_month(spark, month: str):
    src = f"file://{DATA}/tlc/yellow/yellow_tripdata_{month}.parquet"
    raw = spark.read.parquet(src)
    types = {f.name: f.dataType for f in TRIP_JSON_SCHEMA.fields}
    cols = []
    for name in TLC_COLUMNS:
        if name not in raw.columns:  # le schéma TLC varie selon les mois
            cols.append(F.lit(None).cast(types[name]).alias(name))
        elif isinstance(types[name], StringType):  # timestamps : type d'origine conservé
            cols.append(F.col(name))
        else:
            cols.append(F.col(name).cast(types[name]).alias(name))
    return (
        raw.select(*cols)
        .withColumn("source", F.lit("tlc_parquet"))
        .withColumn("source_month", F.lit(month))
        .withColumn("ingested_at", F.current_timestamp())
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    args = ap.parse_args()
    spark = get_spark("bronze-batch")

    for m in months(args.start, args.end):
        df = load_month(spark, m)
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"source_month = '{m}'")
            .partitionBy("source_month")
            .save(path("bronze", "tlc_trips_batch"))
        )
        print(f"[bronze] {m} OK")

    # Référentiels (zones, météo, calendrier) : copie brute + métadonnées d'ingestion
    for name, reader in {
        "zones": lambda: spark.read.option("header", True).csv(f"file://{DATA}/ref/taxi_zone_lookup.csv"),
        "weather": lambda: spark.read.option("header", True).csv(f"file://{DATA}/ref/weather_hourly.csv"),
        "calendar": lambda: spark.read.option("header", True).csv(f"file://{DATA}/ref/calendar.csv"),
    }.items():
        (
            reader()
            .withColumn("source", F.lit(f"ref:{name}"))
            .withColumn("ingested_at", F.current_timestamp())
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(path("bronze", name))
        )
        print(f"[bronze] ref {name} OK")


if __name__ == "__main__":
    main()
