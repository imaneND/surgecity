
#!/usr/bin/env bash
# Soumet un job PySpark au cluster standalone : scripts/submit.sh spark_jobs/batch/silver_batch.py --start 2025-01 --end 2025-10
set -euo pipefail
JOB="$1"; shift
PACKAGES="io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.7.4"
exec spark-submit \
  --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/opt/ivy \
  --conf spark.driver.host="$(hostname -i)" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max="${SPARK_CORES_MAX:-2}" \
  --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-2g}" \
  --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-1g}" \
  --conf spark.sql.adaptive.enabled=true \
  "$JOB" "$@"
