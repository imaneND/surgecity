"""SCORING (rôle B) : prédit la demande et la tension à t+30 min pour toutes les zones.

Utilise les MÊMES fonctions de features que l'entraînement (cohérence train/serve),
charge les modèles "champion" depuis le registre MLflow, applique la règle de surge,
écrit Gold (predictions) et la couche de service (PostgreSQL).
"""

from datetime import timedelta
from pathlib import Path

import mlflow
import mlflow.spark
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from surgecity import config, serving
from surgecity.config import HORIZON_SLOTS, SLOT_MINUTES, path
from surgecity.gold_logic import build_features, densify, prepare_model_input, surge_multiplier
from surgecity.spark_session import get_spark

MIN_DEMAND = 5.0  # plancher de 5 courses : le même que dans la définition de l'étiquette de tension


def main() -> None:
    spark = get_spark("score-latest")
    mlflow.set_tracking_uri(config.MLFLOW_URI)
    read = lambda layer, t: spark.read.format("delta").load(path(layer, t))  # noqa: E731

    serving_tbl = read("gold", "demand_serving")
    t_max = serving_tbl.agg(F.max("slot_start")).collect()[0][0]
    window_start = t_max - timedelta(days=3)  # >= 96 créneaux d'historique
    recent = serving_tbl.filter(F.col("slot_start") >= F.lit(window_start))

    dense = densify(recent, read("silver", "zones"), str(window_start), str(t_max))
    feat = build_features(dense, read("silver", "weather"), read("silver", "calendar"))
    latest = prepare_model_input(feat.filter(F.col("slot_start") == F.lit(t_max)))

    # Dossier partagé entre le driver Spark et les workers.
    shared_tmp = Path("/opt/surgecity/.mlflow_tmp")
    demand_tmp = shared_tmp / "demand_download"
    tension_tmp = shared_tmp / "tension_download"
    dfs_tmp = shared_tmp / "dfs"

    demand_tmp.mkdir(parents=True, exist_ok=True)
    tension_tmp.mkdir(parents=True, exist_ok=True)
    dfs_tmp.mkdir(parents=True, exist_ok=True)

    reg = mlflow.spark.load_model(
        f"models:/{config.MODEL_NAME_DEMAND}@champion",
        dst_path=str(demand_tmp),
        dfs_tmpdir=str(dfs_tmp),
    )
    clf = mlflow.spark.load_model(
        f"models:/{config.MODEL_NAME_TENSION}@champion",
        dst_path=str(tension_tmp),
        dfs_tmpdir=str(dfs_tmp),
    )

    out = reg.transform(latest).select("zone", "slot_start", F.col("prediction").alias("pred_demand"))
    cls = clf.transform(latest).select("zone", vector_to_array("probability")[1].alias("tension_prob"))
    res = (
        out.join(cls, "zone")
        .withColumn("target_slot", F.col("slot_start") + F.expr(f"INTERVAL {SLOT_MINUTES * HORIZON_SLOTS} MINUTES"))
        .withColumn("pred_demand", F.greatest(F.col("pred_demand"), F.lit(0.0)))
        .withColumn("tension_flag", (F.col("tension_prob") >= 0.5) & (F.col("pred_demand") >= MIN_DEMAND))
        .withColumn(
            "surge_multiplier",
            F.when(F.col("pred_demand") < MIN_DEMAND, F.lit(1.0)).otherwise(surge_multiplier(F.col("tension_prob"))),
        )
        .withColumn("scored_at", F.current_timestamp())
    )
    res.write.format("delta").mode("append").save(path("gold", "predictions"))

    rows = [
        (
            r["zone"],
            r["slot_start"],
            r["target_slot"],
            float(r["pred_demand"]),
            float(r["tension_prob"]),
            bool(r["tension_flag"]),
            float(r["surge_multiplier"]),
        )
        for r in res.collect()
    ]
    serving.upsert(
        "predictions",
        ["zone", "slot_start", "target_slot", "pred_demand", "tension_prob", "tension_flag", "surge_multiplier"],
        ["zone", "target_slot"],
        rows,
    )
    print(f"[score] {len(rows)} zones scorées pour {t_max} -> +30 min")


if __name__ == "__main__":
    main()
