import importlib.util
import os
import random

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor

from surgecity.gold_logic import FEATURE_COLS

SPEC = importlib.util.spec_from_file_location(
    "train_models",
    os.path.join(
        os.path.dirname(__file__),
        "..",
        "..",
        "spark_jobs",
        "ml",
        "train_models.py",
    ),
)
tm = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(tm)


def _data(spark, n=400):
    random.seed(1)
    rows = []

    for _ in range(n):
        lag96 = random.uniform(0, 50)
        feats = [lag96 * random.uniform(0.8, 1.2) for _ in range(6)] + [
            random.randint(0, 23),
            3,
            0,
            0,
            12.0,
            0.0,
            4.0,
        ]

        d = dict(zip(FEATURE_COLS, feats, strict=False))
        d["lag_96"] = lag96
        d["y_demand"] = lag96 * 1.1 + random.uniform(-2, 2)
        d["tension"] = int(d["y_demand"] > 35)
        rows.append(d)

    return spark.createDataFrame(rows)


def test_regression_pipeline_and_metrics(spark):
    df = _data(spark)
    asm = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features")

    model = Pipeline(
        stages=[
            asm,
            GBTRegressor(labelCol="y_demand", maxIter=10, seed=1),
        ]
    ).fit(df)

    m = tm.regression_metrics(model.transform(df), df, "y_demand")
    assert m["rmse"] < m["baseline_rmse"] * 1.5 and m["r2"] > 0.8


def test_classification_pipeline_and_metrics(spark):
    df = _data(spark)
    asm = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features")

    model = Pipeline(
        stages=[
            asm,
            RandomForestClassifier(
                labelCol="tension",
                numTrees=10,
                seed=1,
            ),
        ]
    ).fit(df)

    m = tm.classification_metrics(model.transform(df), "tension")
    assert m["auc"] > 0.9 and 0 <= m["f1"] <= 1
