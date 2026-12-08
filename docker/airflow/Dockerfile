# Airflow + client Docker (les tâches font "docker exec" dans le conteneur spark-client)
FROM apache/airflow:2.10.2-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends docker.io \
 && rm -rf /var/lib/apt/lists/*
USER airflow
