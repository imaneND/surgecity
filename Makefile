.RECIPEPREFIX = >
.DEFAULT_GOAL := help
SHELL := /bin/bash
SPARK := docker compose exec -T spark-client /opt/surgecity/scripts/submit.sh
-include .env
export

help: ## Liste des commandes
> @grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-18s %s\n",$$1,$$2}'

venv: ## Environnement Python local (tests, lint)
> python3.11 -m venv .venv && . .venv/bin/activate && pip install -U pip && pip install -r requirements/dev.txt && pre-commit install

keys: ## Génère FERNET_KEY et SECRET_KEY à copier dans .env
> @python3 -c "import base64,os;print('AIRFLOW_FERNET_KEY='+base64.urlsafe_b64encode(os.urandom(32)).decode())"
> @python3 -c "import secrets;print('SUPERSET_SECRET_KEY='+secrets.token_urlsafe(42))"
> @python3 -c "import secrets;print('PII_SALT='+secrets.token_urlsafe(32))"

build: ## Construit les images
> docker compose build

up-core: ## Stockage + ingestion + Spark + MLflow (sans streaming)
> docker compose up -d minio minio-init postgres-meta kafka kafka-init postgres-oltp debezium nifi spark-master spark-worker spark-client mlflow

up-serving: ## Airflow, Superset, Grafana, Prometheus
> docker compose up -d airflow-init airflow-webserver airflow-scheduler superset prometheus kafka-exporter grafana

up-speed: ## Démarre le chemin speed (streaming)
> docker compose --profile speed up -d spark-speed

down: ## Arrête tout (garde les volumes)
> docker compose --profile speed --profile tools down

reset: ## DANGER : arrête et supprime les volumes
> docker compose --profile speed --profile tools down -v

data: ## Télécharge TLC + référentiels (venv actif)
> python scripts/download_tlc.py --start $(BATCH_START) --end $(REPLAY_MONTH)
> python scripts/fetch_reference.py --start $(BATCH_START)-01 --end $(REPLAY_MONTH)-30

cdc: ## Données OLTP + enregistrement du connecteur Debezium
> docker compose --profile tools run --rm generator --seed
> ./scripts/register_debezium.sh

oltp-stream: ## Flux d'événements OLTP continu (Ctrl-C pour arrêter)
> docker compose --profile tools run --rm generator --stream --rate 20

replay: ## Rejoue le mois REPLAY_MONTH via NiFi -> Kafka
> docker compose --profile tools run --rm replay --month $(REPLAY_MONTH) --speed 3600 --sink nifi

batch: ## Pipeline batch complet sans Airflow
> $(SPARK) /opt/surgecity/spark_jobs/batch/bronze_batch.py --start $(BATCH_START) --end $(BATCH_END)
> $(SPARK) /opt/surgecity/spark_jobs/batch/silver_batch.py --start $(BATCH_START) --end $(BATCH_END)
> $(SPARK) /opt/surgecity/spark_jobs/batch/gold_batch.py

train: ## Entraîne et enregistre les deux modèles
> $(SPARK) /opt/surgecity/spark_jobs/ml/train_models.py --task regression
> $(SPARK) /opt/surgecity/spark_jobs/ml/train_models.py --task classification

serve: ## Réconciliation, export, scoring
> $(SPARK) /opt/surgecity/spark_jobs/batch/gold_serving.py
> $(SPARK) /opt/surgecity/spark_jobs/serving/export_to_postgres.py
> $(SPARK) /opt/surgecity/spark_jobs/ml/score_latest.py

inspect: ## Aperçu d'une table Delta : make inspect T=silver/trips_batch [G=colonne]
> $(SPARK) /opt/surgecity/scripts/inspect_table.py $(subst /, ,$(T)) $(G)

catalog: ## Catalogue + contrôle RGPD
> docker compose exec -T spark-client /opt/surgecity/scripts/submit.sh /opt/surgecity/governance/catalog.py

lint: ## Qualité de code
> ruff check . && ruff format --check .

test: ## Tests unitaires (venv, Java 17 requis)
> python -m pytest tests/unit -q

test-docker: ## Tests unitaires dans le conteneur Spark (aucun Java local)
> docker compose exec -T spark-client bash -c "pip install -q pytest && cd /opt/surgecity && python -m pytest tests/unit -q"

smoke: ## Tests de bout en bout (stack démarrée, données chargées)
> ./scripts/smoke_test.sh
