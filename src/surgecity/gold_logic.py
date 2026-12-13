"""Logique Gold (rôle B) : agrégats 15 min, grille dense, features ML.

Fonctions PARTAGÉES par le batch (entraînement), le speed (agrégats temps réel)
et le scoring : les features d'entraînement et de prédiction sont identiques.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from surgecity.config import HORIZON_SLOTS, SLOT_MINUTES

FEATURE_COLS = [
    "lag_1",
    "lag_2",
    "lag_4",
    "lag_96",
    "roll_mean_4",
    "roll_mean_16",
    "hour",
    "dow",
    "is_weekend",
    "is_holiday",
    "temperature_2m",
    "precipitation",
    "wind_speed_10m",
]


def demand_by_slot(trips: DataFrame) -> DataFrame:
    """Demande par zone et créneau de 15 min (trips = Silver valide)."""
    return (
        trips.groupBy(F.window("pickup_ts", f"{SLOT_MINUTES} minutes").alias("w"), "pu_zone")
        .agg(
            F.count(F.lit(1)).cast("int").alias("demand"),
            F.avg("total_amount").alias("avg_fare"),
            F.avg("trip_distance").alias("avg_distance"),
            F.avg("trip_minutes").alias("avg_minutes"),
        )
        .select(
            F.col("pu_zone").alias("zone"),
            F.col("w.start").alias("slot_start"),
            "demand",
            "avg_fare",
            "avg_distance",
            "avg_minutes",
        )
    )


def densify(demand: DataFrame, zones: DataFrame, start: str, end: str) -> DataFrame:
    """Grille complète zone x créneau (les créneaux sans course valent 0).

    Indispensable : sans grille dense, un lag 'n créneaux' ne serait pas un lag temporel.
    """
    spark = demand.sparkSession
    grid = spark.sql(
        f"SELECT explode(sequence(to_timestamp('{start}'), to_timestamp('{end}'), "
        f"interval {SLOT_MINUTES} minutes)) AS slot_start"
    ).crossJoin(zones.select(F.col("zone")).distinct())
    return grid.join(demand.select("zone", "slot_start", "demand"), ["zone", "slot_start"], "left").withColumn(
        "demand", F.coalesce("demand", F.lit(0))
    )


def build_features(dense: DataFrame, weather: DataFrame, calendar: DataFrame) -> DataFrame:
    """Features temporelles (lags, moyennes glissantes) + calendrier + météo.

    - Tous les lags regardent UNIQUEMENT le passé (pas de fuite de données).
    - y_demand = demande au créneau t + 30 min ; le label de tension est ajouté plus tard.
    """
    w = Window.partitionBy("zone").orderBy("slot_start")
    past4 = w.rowsBetween(-4, -1)
    past16 = w.rowsBetween(-16, -1)

    df = (
        dense.withColumn("lag_1", F.lag("demand", 1).over(w))
        .withColumn("lag_2", F.lag("demand", 2).over(w))
        .withColumn("lag_4", F.lag("demand", 4).over(w))
        .withColumn("lag_96", F.lag("demand", 96).over(w))  # même heure la veille
        .withColumn("roll_mean_4", F.avg("demand").over(past4))
        .withColumn("roll_mean_16", F.avg("demand").over(past16))
        .withColumn("y_demand", F.lead("demand", HORIZON_SLOTS).over(w))
        .withColumn("hour", F.hour("slot_start"))
        .withColumn("dow", F.dayofweek("slot_start"))
        .withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
        .withColumn("slot_date", F.to_date("slot_start"))
        .withColumn("slot_hour_ts", F.date_trunc("hour", "slot_start"))
    )
    df = df.join(F.broadcast(calendar.select("slot_date", "is_holiday")), "slot_date", "left").join(
        F.broadcast(
            weather.select(
                F.col("hour_ts").alias("slot_hour_ts"),
                "temperature_2m",
                "precipitation",
                "wind_speed_10m",
            )
        ),
        "slot_hour_ts",
        "left",
    )
    return df.fillna({"is_holiday": 0, "precipitation": 0.0}).drop("slot_date", "slot_hour_ts")


def add_tension_label(feat: DataFrame, cutoff: str) -> DataFrame:
    """Label de tension selon le P90 de la zone et de l'heure prédite."""

    target_hour = F.hour(
        F.expr(f"slot_start + INTERVAL {HORIZON_SLOTS * SLOT_MINUTES} MINUTES")
    )

    train = (
        feat.filter(
            (F.col("slot_start") < F.lit(cutoff).cast("timestamp"))
            & F.col("y_demand").isNotNull()
        )
        .withColumn("target_hour", target_hour)
    )

    thr = train.groupBy("zone", "target_hour").agg(
        F.expr("percentile_approx(y_demand, 0.9)").alias("p90_demand")
    )

    return (
        feat.withColumn("target_hour", target_hour)
        .join(F.broadcast(thr), ["zone", "target_hour"], "left")
        .withColumn(
            "tension",
            (
                F.col("y_demand")
                >= F.greatest(F.col("p90_demand"), F.lit(5.0))
            ).cast("int"),
        )
        .drop("target_hour")
    )


def prepare_model_input(df: DataFrame) -> DataFrame:
    """Même préparation à l'entraînement et au scoring (cohérence train/serve)."""
    return df.filter(F.col("lag_96").isNotNull()).fillna(0, subset=FEATURE_COLS)


def surge_multiplier(prob: F.Column) -> F.Column:
    """Règle de décision : pas de majoration sous 0.5 de probabilité de tension,
    puis +0.3 par tranche de 0.1 au-dessus, plafonné à 2.5x."""
    return F.when(prob < 0.5, F.lit(1.0)).otherwise(F.least(F.lit(2.5), F.round(F.lit(1.0) + (prob - 0.5) * 3.0, 2)))
