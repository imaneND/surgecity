"""CHEMIN SPEED, couches BRONZE et SILVER (rôle A).

  Kafka tlc.trips    -> Bronze (brut) -> Silver (GX + quarantaine + MERGE)
  Kafka cdc.public.* -> Bronze (brut) -> Silver (pseudonymisation, MERGE, droit à l'effacement)

Chaque micro-lot est idempotent (MERGE) : un redémarrage ou un rejeu ne crée aucun doublon.
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from surgecity import config, serving
from surgecity.config import path
from surgecity.pii import age_band, pseudonymize
from surgecity.quality import trips_suite, validate
from surgecity.schemas import BRONZE_KAFKA_SCHEMA, CDC_TABLE_SCHEMAS, TRIP_JSON_SCHEMA
from surgecity.silver_rules import type_trips, with_reject_reason
from surgecity.speed_common import MAX_OFFSETS, TRIGGER, ckpt


def upsert_delta(spark: SparkSession, df: DataFrame, target: str, cond: str, partition: str | None = None) -> None:
    """Crée la table au premier lot, puis MERGE insert-only (append-only => relisible en flux)."""
    if not DeltaTable.isDeltaTable(spark, target):
        w = df.limit(0).write.format("delta")
        (w.partitionBy(partition) if partition else w).save(target)
    DeltaTable.forPath(spark, target).alias("t").merge(df.alias("s"), cond).whenNotMatchedInsertAll().execute()


# ----------------------------------------------------------------------------------------
# BRONZE : copie brute + métadonnées (topic, partition, offset, horodatage d'ingestion)
# ----------------------------------------------------------------------------------------
def _kafka_raw(spark: SparkSession, **opts) -> DataFrame:
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .option("failOnDataLoss", "false")
    )
    for k, v in opts.items():
        reader = reader.option(k, v)
    return reader.load().select(
        F.col("value").cast("string").alias("value"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingested_at"),
        F.lit("kafka").alias("source"),
    )


def ensure_bronze(spark: SparkSession, target: str, partition: str | None = None) -> None:
    """Crée la table Bronze vide si besoin : les requêtes Silver peuvent alors démarrer tout de suite."""
    if not DeltaTable.isDeltaTable(spark, target):
        w = spark.createDataFrame([], BRONZE_KAFKA_SCHEMA).write.format("delta")
        (w.partitionBy(partition) if partition else w).save(target)


def start_bronze_trips(spark):
    ensure_bronze(spark, path("bronze", "tlc_trips_stream"))
    return (
        _kafka_raw(spark, subscribe=config.TOPIC_TRIPS)
        .writeStream.format("delta")
        .option("checkpointLocation", ckpt("bronze_trips"))
        .trigger(processingTime=TRIGGER)
        .outputMode("append")
        .start(path("bronze", "tlc_trips_stream"))
    )


def start_bronze_cdc(spark):
    ensure_bronze(spark, path("bronze", "cdc_raw"), partition="topic")
    return (
        _kafka_raw(spark, subscribePattern=config.CDC_TOPIC_PATTERN)
        .writeStream.format("delta")
        .option("checkpointLocation", ckpt("bronze_cdc"))
        .trigger(processingTime=TRIGGER)
        .partitionBy("topic")
        .outputMode("append")
        .start(path("bronze", "cdc_raw"))
    )


# ----------------------------------------------------------------------------------------
# SILVER trips : parse JSON -> règles partagées -> GX -> quarantaine / MERGE
# ----------------------------------------------------------------------------------------
def process_trips(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return
    spark = batch_df.sparkSession
    parsed = batch_df.select(F.from_json("value", TRIP_JSON_SCHEMA).alias("j"), "ingested_at").select(
        "j.*", "ingested_at"
    )
    typed = with_reject_reason(type_trips(parsed)).cache()
    total = typed.count()

    gate = validate(typed, trips_suite())  # contrôle GX du micro-lot
    invalid = typed.filter(F.col("reject_reason").isNotNull())
    rejected = invalid.count()
    serving.log_quality("speed", "trips", batch_id, total, rejected, gate.success, gate.success_pct)

    if rejected:
        invalid.withColumn("source", F.lit("speed")).withColumn("quarantined_at", F.current_timestamp()).write.format(
            "delta"
        ).mode("append").save(path("quarantine", "trips_speed"))

    valid = (
        typed.filter(F.col("reject_reason").isNull())
        .drop("reject_reason")
        .dropDuplicates(["trip_id"])
        .withColumn("source", F.lit("speed"))
    )
    upsert_delta(
        spark,
        valid,
        path("silver", "trips_speed"),
        "t.trip_id = s.trip_id AND t.pickup_date = s.pickup_date",
        partition="pickup_date",
    )
    typed.unpersist()


def start_silver_trips(spark):
    return (
        spark.readStream.format("delta")
        .load(path("bronze", "tlc_trips_stream"))
        .writeStream.foreachBatch(process_trips)
        .option("checkpointLocation", ckpt("silver_trips"))
        .trigger(processingTime=TRIGGER)
        .start()
    )


# ----------------------------------------------------------------------------------------
# SILVER CDC : pseudonymisation, MERGE (insert/update/delete), droit à l'effacement
# ----------------------------------------------------------------------------------------
def _decode(micro: DataFrame, table: str) -> DataFrame:
    """Enveloppe Debezium -> colonnes de la table + op + ts_ms (dernier état par clé)."""
    schema = CDC_TABLE_SCHEMAS[table]
    rec = micro.filter(F.col("topic") == f"cdc.public.{table}").select(
        F.get_json_object("value", "$.op").alias("cdc_op"),
        F.get_json_object("value", "$.ts_ms").cast("long").alias("cdc_ts_ms"),
        F.get_json_object("value", "$.after").alias("after"),
        F.get_json_object("value", "$.before").alias("before"),
    )
    return rec.withColumn("img", F.from_json(F.coalesce("after", "before"), schema)).select(
        "cdc_op", "cdc_ts_ms", "img.*"
    )


def _latest(df: DataFrame, key: str) -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col("cdc_ts_ms").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _merge_cdc(spark, src: DataFrame, target: str, key: str) -> None:
    if not DeltaTable.isDeltaTable(spark, target):
        src.limit(0).write.format("delta").save(target)
    (
        DeltaTable.forPath(spark, target)
        .alias("t")
        .merge(src.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedDelete(condition="s.cdc_op = 'd'")
        .whenMatchedUpdateAll(condition="s.cdc_ts_ms >= t.cdc_ts_ms")
        .whenNotMatchedInsertAll(condition="s.cdc_op <> 'd'")
        .execute()
    )


def process_cdc(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return
    spark = batch_df.sparkSession

    # passengers : on ne garde ni identifiant clair ni date de naissance (minimisation)
    p = _latest(_decode(batch_df, "passengers"), "passenger_id")
    if not p.rdd.isEmpty():
        p_silver = p.select(
            pseudonymize(F.col("passenger_id")).alias("passenger_key"),
            age_band(F.col("birth_year")).alias("age_band"),
            (F.col("created_at") / 1000).cast("timestamp").alias("created_at"),
            "cdc_op",
            "cdc_ts_ms",
        )
        _merge_cdc(spark, p_silver, path("silver", "passengers"), "passenger_key")
        # Droit à l'effacement : le passager supprimé est dé-lié de ses réservations
        erased = [r[0] for r in p_silver.filter("cdc_op = 'd'").select("passenger_key").collect()]
        if erased and DeltaTable.isDeltaTable(spark, path("silver", "bookings")):
            DeltaTable.forPath(spark, path("silver", "bookings")).update(
                F.col("passenger_key").isin(erased), {"passenger_key": F.lit(None).cast("string")}
            )

    d = _latest(_decode(batch_df, "drivers"), "driver_id")
    if not d.rdd.isEmpty():
        d_silver = d.select(
            pseudonymize(F.col("driver_id")).alias("driver_key"),
            F.col("home_zone"),
            F.col("status"),
            (F.col("created_at") / 1000).cast("timestamp").alias("created_at"),
            "cdc_op",
            "cdc_ts_ms",
        )
        _merge_cdc(spark, d_silver, path("silver", "drivers"), "driver_key")

    b = _latest(_decode(batch_df, "bookings"), "booking_id")
    if not b.rdd.isEmpty():
        b_silver = b.select(
            "booking_id",
            pseudonymize(F.col("passenger_id")).alias("passenger_key"),
            pseudonymize(F.col("driver_id")).alias("driver_key"),
            "pickup_zone",
            "dropoff_zone",
            (F.col("requested_at") / 1000).cast("timestamp").alias("requested_at"),
            "status",
            "surge_multiplier",
            "fare_estimate",
            (F.col("updated_at") / 1000).cast("timestamp").alias("updated_at"),
            "cdc_op",
            "cdc_ts_ms",
        )
        _merge_cdc(spark, b_silver, path("silver", "bookings"), "booking_id")


def start_silver_cdc(spark):
    return (
        spark.readStream.format("delta")
        .load(path("bronze", "cdc_raw"))
        .writeStream.foreachBatch(process_cdc)
        .option("checkpointLocation", ckpt("silver_cdc"))
        .trigger(processingTime=TRIGGER)
        .start()
    )
