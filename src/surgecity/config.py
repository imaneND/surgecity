"""Configuration centrale : chemins Delta, topics Kafka, accès MinIO/Postgres.

Tout vient de variables d'environnement (fichier .env) : aucun secret dans le code.
"""

import os


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Variable d'environnement manquante : {name}")
    return value


# --- Stockage lakehouse (MinIO, protocole S3) -------------------------------
MINIO_ENDPOINT = env("MINIO_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = env("SPARK_S3_ACCESS_KEY", "svc_spark")
S3_SECRET_KEY = env("SPARK_S3_SECRET_KEY", "change-me-spark")


LAKE_ROOT = os.getenv("LAKE_ROOT")  # ex. /tmp/lake pour tester sans MinIO


def path(layer: str, table: str) -> str:
    """Chemin Delta d'une table : path('silver', 'trips_batch') -> s3a://silver/trips_batch"""
    if LAKE_ROOT:
        return f"{LAKE_ROOT}/{layer}/{table}"
    return f"s3a://{layer}/{table}"


# --- Kafka ---------------------------------------------------------------------
KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_TRIPS = "tlc.trips"
CDC_TOPIC_PATTERN = r"cdc\.public\..*"

# --- Serving (PostgreSQL) ---------------------------------------------------------
PG_HOST = env("SERVING_PG_HOST", "postgres-meta")
PG_PORT = int(env("SERVING_PG_PORT", "5432"))
PG_DB = env("SERVING_PG_DB", "serving")
PG_USER = env("SERVING_PG_USER", "serving")
PG_PASSWORD = env("SERVING_PG_PASSWORD", "change-me-serving")

# --- RGPD ----------------------------------------------------------------------------
PII_SALT = env("PII_SALT", "change-me-salt")

# --- MLflow --------------------------------------------------------------------------
MLFLOW_URI = env("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODEL_NAME_DEMAND = "surgecity_demand"
MODEL_NAME_TENSION = "surgecity_tension"

# --- Paramètres métier ---------------------------------------------------------------
SLOT_MINUTES = 15
HORIZON_SLOTS = 2  # prévision à 30 minutes = 2 créneaux de 15 min
TRAIN_CUTOFF = env("TRAIN_CUTOFF", "2025-09-01")  # tout ce qui précède = entraînement
