#!/bin/bash
# Crée les bases/rôles des services (Airflow, MLflow, Superset, serving). Exécuté au premier démarrage.
set -euo pipefail

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" <<SQL
CREATE ROLE airflow LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
CREATE ROLE mlflow LOGIN PASSWORD '${MLFLOW_DB_PASSWORD}';
CREATE ROLE superset LOGIN PASSWORD '${SUPERSET_DB_PASSWORD}';
CREATE ROLE serving LOGIN PASSWORD '${SERVING_PG_PASSWORD}';
CREATE ROLE analyst_ro LOGIN PASSWORD '${ANALYST_DB_PASSWORD}';
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE mlflow OWNER mlflow;
CREATE DATABASE superset OWNER superset;
CREATE DATABASE serving OWNER serving;
SQL

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d serving -f /sql/serving_schema.sql
