# Airflow + client Docker récent (les tâches font "docker exec" dans le conteneur spark-client)
FROM apache/airflow:2.10.2-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
 && curl -fsSL https://download.docker.com/linux/static/stable/x86_64/docker-27.3.1.tgz \
    | tar -xz --strip-components=1 -C /usr/local/bin docker/docker \
 && rm -rf /var/lib/apt/lists/*
USER airflow