"""SCORING (rôle B) : prédit la demande et la tension à t+30 min pour toutes les zones.

Utilise les MÊMES fonctions de features que l'entraînement (cohérence train/serve),
charge les modèles "champion" depuis le registre MLflow, applique la règle de surge,
écrit Gold (predictions) et la couche de service (PostgreSQL).
"""

import os
import shutil
from datetime import timedelta

import mlflow
import mlflow.spark
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from surgecity import config, serving
from surgecity.config import HORIZON_SLOTS, SLOT_MINUTES, path
from surgecity.gold_logic import build_features, densify, prepare_model_input, surge_multiplier
from surgecity.spark_session import get_spark

DFS_TMP = os.getenv("MLFLOW_DFS_TMPDIR", "/opt/surgecity/data/mlflow_tmp")


def load_champion(name: str) -> PipelineModel:
    """Télécharge le modèle champion dans un dossier partagé driver/executors, puis le charge."""
    dst = os.path.join(DFS_TMP, "score", name)
    shutil.rmtree(dst, ignore_errors=True)
    os.makedirs(dst, exist_ok=True)
    local = mlflow.artifacts.download_artifacts(artifact_uri=f"models:/{name}@champion", dst_path=dst)
    return PipelineModel.load("file://" + os.path.join(local, "sparkml"))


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

    reg = load_champion(config.MODEL_NAME_DEMAND)
    clf = load_champion(config.MODEL_NAME_TENSION)
    out = reg.transform(latest).select("zone", "slot_start", F.col("prediction").alias("pred_demand"))
    cls = clf.transform(latest).select("zone", vector_to_array("probability")[1].alias("tension_prob"))
    res = (
        out.join(cls, "zone")
        .withColumn("target_slot", F.col("slot_start") + F.expr(f"INTERVAL {SLOT_MINUTES * HORIZON_SLOTS} MINUTES"))
        .withColumn("pred_demand", F.greatest(F.col("pred_demand"), F.lit(0.0)))
        .withColumn("tension_flag", F.col("tension_prob") >= 0.5)
        .withColumn("surge_multiplier", surge_multiplier(F.col("tension_prob")))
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
