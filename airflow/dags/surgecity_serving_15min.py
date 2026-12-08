"""DAG de service : toutes les 15 min, réconcilie batch + speed, exporte et re-score."""
 
from datetime import datetime
 
from _common import DEFAULT_ARGS, spark_submit
 
from airflow import DAG
 
with DAG(
    dag_id="surgecity_serving_15min",
    description="Réconciliation Lambda -> export PostgreSQL -> scoring à +30 min",
    start_date=datetime(2025, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["surgecity", "speed", "serving"],
    doc_md=__doc__,
) as dag:
    reconcile = spark_submit("gold_reconciliation", "spark_jobs/batch/gold_serving.py")
    export = spark_submit("export_to_serving", "spark_jobs/serving/export_to_postgres.py")
    score = spark_submit("score_latest", "spark_jobs/ml/score_latest.py")
    reconcile >> export >> score
