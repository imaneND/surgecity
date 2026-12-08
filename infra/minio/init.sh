#!/bin/sh
# Buckets du lakehouse + comptes applicatifs (moindre privilège). Idempotent.
set -eu

mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"

for b in bronze silver gold quarantine checkpoints mlflow; do
  mc mb --ignore-existing "local/$b"
done

# Politique "pipeline" : lecture/écriture sur tous les buckets
cat > /tmp/pipeline.json <<'POL'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],
"Resource":["arn:aws:s3:::bronze","arn:aws:s3:::bronze/*","arn:aws:s3:::silver","arn:aws:s3:::silver/*",
"arn:aws:s3:::gold","arn:aws:s3:::gold/*","arn:aws:s3:::quarantine","arn:aws:s3:::quarantine/*",
"arn:aws:s3:::checkpoints","arn:aws:s3:::checkpoints/*","arn:aws:s3:::mlflow","arn:aws:s3:::mlflow/*"]}]}
POL

# Politique "analyste" : lecture seule sur Gold uniquement (pas de données brutes ni de quarantaine)
cat > /tmp/analyst.json <<'POL'
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:ListBucket"],
"Resource":["arn:aws:s3:::gold","arn:aws:s3:::gold/*"]}]}
POL

mc admin policy create local pipeline /tmp/pipeline.json || true
mc admin policy create local analyst /tmp/analyst.json || true
mc admin user add local "$SPARK_S3_ACCESS_KEY" "$SPARK_S3_SECRET_KEY" || true
mc admin policy attach local pipeline --user "$SPARK_S3_ACCESS_KEY" || true
mc admin user add local "$ANALYST_S3_ACCESS_KEY" "$ANALYST_S3_SECRET_KEY" || true
mc admin policy attach local analyst --user "$ANALYST_S3_ACCESS_KEY" || true

echo "MinIO prêt : buckets et politiques créés."
