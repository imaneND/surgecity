"""ML (rôle B) : entraînement + évaluation Spark MLlib, suivi MLflow, promotion du champion.

    --task regression          GBTRegressor   -> demande à t+30 min   (RMSE, MAE, R2)
    --task classification      RandomForest   -> zone en tension t+30 (AUC, PR-AUC, F1)

Découpage TEMPOREL (jamais aléatoire) : entraînement < cutoff <= test.
Chaque modèle est comparé à une base naïve ; il n'est promu "champion" que s'il fait mieux
que le champion actuel.
"""

import argparse
import os

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from surgecity import config
from surgecity.config import TRAIN_CUTOFF, path
from surgecity.gold_logic import FEATURE_COLS, prepare_model_input
from surgecity.spark_session import get_spark

DFS_TMP = os.getenv("MLFLOW_DFS_TMPDIR", "/opt/surgecity/data/mlflow_tmp")


def load_split(spark, cutoff: str, label: str, sample: float):
    feat = prepare_model_input(spark.read.format("delta").load(path("gold", "features"))).filter(
        F.col(label).isNotNull()
    )
    ts = F.col("slot_start")
    train = feat.filter(ts < F.lit(cutoff).cast("timestamp")).sample(False, sample, seed=42)
    test = feat.filter(ts >= F.lit(cutoff).cast("timestamp"))
    return train.cache(), test.cache()


def regression_metrics(pred, test, label: str) -> dict:
    ev = RegressionEvaluator(labelCol=label, predictionCol="prediction")
    m = {
        "rmse": ev.setMetricName("rmse").evaluate(pred),
        "mae": ev.setMetricName("mae").evaluate(pred),
        "r2": ev.setMetricName("r2").evaluate(pred),
    }
    # Base naïve : "même créneau hier" (lag_96)
    base = test.withColumn("prediction", F.col("lag_96").cast("double"))
    m["baseline_rmse"] = ev.setMetricName("rmse").evaluate(base)
    m["gain_vs_baseline_pct"] = 100 * (1 - m["rmse"] / m["baseline_rmse"])
    return m


def classification_metrics(pred, label: str) -> dict:
    ev = BinaryClassificationEvaluator(labelCol=label, rawPredictionCol="rawPrediction")
    p = pred.withColumn("p1", vector_to_array("probability")[1]).withColumn("yhat", (F.col("p1") >= 0.5).cast("int"))
    c = p.agg(
        F.sum(((F.col("yhat") == 1) & (F.col(label) == 1)).cast("int")).alias("tp"),
        F.sum(((F.col("yhat") == 1) & (F.col(label) == 0)).cast("int")).alias("fp"),
        F.sum(((F.col("yhat") == 0) & (F.col(label) == 1)).cast("int")).alias("fn"),
    ).collect()[0]
    prec = c["tp"] / max(c["tp"] + c["fp"], 1)
    rec = c["tp"] / max(c["tp"] + c["fn"], 1)
    return {
        "auc": ev.setMetricName("areaUnderROC").evaluate(pred),
        "pr_auc": ev.setMetricName("areaUnderPR").evaluate(pred),
        "precision": prec,
        "recall": rec,
        "f1": 2 * prec * rec / max(prec + rec, 1e-9),
    }


def promote_if_better(client: MlflowClient, name: str, run_id: str, metric: str, higher_is_better: bool) -> str:
    mv = client.search_model_versions(f"name='{name}' and run_id='{run_id}'")[0]
    new = client.get_run(run_id).data.metrics[metric]
    try:
        champ = client.get_model_version_by_alias(name, "champion")
        old = client.get_run(champ.run_id).data.metrics[metric]
        better = new > old if higher_is_better else new < old
    except Exception:  # pas encore de champion
        old, better = None, True
    if better:
        client.set_registered_model_alias(name, "champion", mv.version)
    print(f"[mlflow] {name} v{mv.version} {metric}={new:.4f} (champion précédent={old}) promu={better}")
    return mv.version


def run(task: str, cutoff: str, sample: float, max_iter: int) -> None:
    spark = get_spark(f"train-{task}")
    mlflow.set_tracking_uri(config.MLFLOW_URI)
    mlflow.set_experiment("surgecity")
    client = MlflowClient()

    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features", handleInvalid="keep")

    if task == "regression":
        label, name, metric, hib = "y_demand", config.MODEL_NAME_DEMAND, "rmse", False
        train, test = load_split(spark, cutoff, label, sample)
        algo = GBTRegressor(featuresCol="features", labelCol=label, maxIter=max_iter, maxDepth=6, stepSize=0.1, seed=42)
        params = {"maxIter": max_iter, "maxDepth": 6, "stepSize": 0.1}
    else:
        label, name, metric, hib = "tension", config.MODEL_NAME_TENSION, "auc", True
        train, test = load_split(spark, cutoff, label, sample)
        pos = train.filter(F.col(label) == 1).count()
        ratio = (train.count() - pos) / max(pos, 1)  # pondération des classes (tension = rare)
        train = train.withColumn("w", F.when(F.col(label) == 1, F.lit(ratio)).otherwise(F.lit(1.0)))
        algo = RandomForestClassifier(
            featuresCol="features", labelCol=label, weightCol="w", numTrees=max_iter, maxDepth=8, seed=42
        )
        params = {"numTrees": max_iter, "maxDepth": 8, "class_weight_ratio": round(ratio, 2)}

    with mlflow.start_run(run_name=f"{task}-{cutoff}") as run_:
        mlflow.log_params(
            {
                **params,
                "cutoff": cutoff,
                "sample_fraction": sample,
                "n_features": len(FEATURE_COLS),
                "features": ",".join(FEATURE_COLS),
            }
        )
        model = Pipeline(stages=[assembler, algo]).fit(train)
        pred = model.transform(test)

        m = regression_metrics(pred, test, label) if task == "regression" else classification_metrics(pred, label)
        mlflow.log_metrics(m)
        mlflow.spark.log_model(model, "model", registered_model_name=name, dfs_tmpdir=DFS_TMP)
        print("[ml] métriques :", {k: round(v, 4) for k, v in m.items()})
        promote_if_better(client, name, run_.info.run_id, metric, hib)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", choices=["regression", "classification"], required=True)
    ap.add_argument("--cutoff", default=TRAIN_CUTOFF)
    ap.add_argument("--sample", type=float, default=0.3, help="fraction du train (machine locale)")
    ap.add_argument("--max-iter", type=int, default=40)
    a = ap.parse_args()
    run(a.task, a.cutoff, a.sample, a.max_iter)
