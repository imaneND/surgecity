"""Helpers communs aux DAG : exécution d'un job Spark dans le conteneur spark-client."""
 
from datetime import timedelta
 
from airflow.operators.bash import BashOperator
 
DEFAULT_ARGS = {
    "owner": "surgecity",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}
CLIENT = "surgecity-spark-client"
 
 
def spark_submit(task_id: str, job: str, args: str = "", **kwargs) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"docker exec {CLIENT} /opt/surgecity/scripts/submit.sh /opt/surgecity/{job} {args}",
        **kwargs,
    )
 
 
def python_in_client(task_id: str, script: str, args: str = "", **kwargs) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"docker exec {CLIENT} python /opt/surgecity/{script} {args}",
        **kwargs,
    )
