"""DAG batch : de la donnée brute au modèle promu (chemin BATCH de l'architecture Lambda)."""
 
import os
from datetime import datetime
 
from _common import DEFAULT_ARGS, python_in_client, spark_submit
 
from airflow import DAG
 
START = os.getenv("BATCH_START", "2025-01")
END = os.getenv("BATCH_END", "2025-10")
RANGE = f"--start {START} --end {END}"
 
with DAG(
    dag_id="surgecity_batch_pipeline",
    description="Bronze -> Silver (GX) -> Gold -> entraînement MLlib (MLflow) -> serving",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # déclenché à la demande (ou @daily en production)
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["surgecity", "batch", "mlops"],
    doc_md=__doc__,
) as dag:
    check = python_in_client("check_raw_files", "scripts/check_raw_files.py", RANGE)
    bronze = spark_submit("bronze_batch", "spark_jobs/batch/bronze_batch.py", RANGE)
    silver = spark_submit("silver_batch_gx", "spark_jobs/batch/silver_batch.py", RANGE)
    gold = spark_submit("gold_batch", "spark_jobs/batch/gold_batch.py")
    train_reg = spark_submit("train_regression", "spark_jobs/ml/train_models.py", "--task regression")
    train_clf = spark_submit("train_classification", "spark_jobs/ml/train_models.py", "--task classification")
    reconcile = spark_submit("gold_reconciliation", "spark_jobs/batch/gold_serving.py")
    export = spark_submit("export_to_serving", "spark_jobs/serving/export_to_postgres.py")
    score = spark_submit("score_latest", "spark_jobs/ml/score_latest.py")
 
    check >> bronze >> silver >> gold >> [train_reg, train_clf] >> reconcile >> export >> score

