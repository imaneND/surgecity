# SurgeCity — prévision de la demande de taxis/VTC en temps réel

Plateforme décisionnelle Big Data de bout en bout (architecture **Lambda** en médaillon
Bronze/Silver/Gold sur **Delta Lake**), sur les courses réelles NYC TLC.

## Architecture

Sources : fichiers TLC (batch) · TLC rejoué en flux via **NiFi -> Kafka** (speed) · PostgreSQL via **Debezium** (CDC)
-> Bronze -> Silver (Great Expectations, quarantaine, pseudonymisation) -> Gold (demande 15 min, cube Spark SQL, features)
-> Spark MLlib + MLflow -> PostgreSQL de service -> Superset (BI) + Grafana (temps réel). Orchestration : Airflow.

## Démarrage rapide (Docker Desktop >= 16 Go de RAM, WSL2 sous Windows)

```bash
cp .env.example .env   # puis remplacer les "change-me" (make keys)
make venv && source .venv/bin/activate && make data
make build && make up-core && make cdc
make batch && make train
make up-speed && make replay   # dans un autre terminal : make oltp-stream
make up-serving && make serve
make smoke
```

## Interfaces

Airflow :8088 · MLflow :5000 · Superset :8089 · Grafana :3000 · MinIO :9001 · NiFi :8443 · Spark :8080

## Qualité

`make lint` · `make test` · `make smoke` · CI GitHub Actions (`.github/workflows/ci.yml`)

## Gouvernance et RGPD

`docs/registre_traitements.md` · `governance/data_dictionary.yml` · `make catalog`

## Équipe

Voir `docs/CONTRIBUTIONS.md` (rôles A, B, C) et l'historique Git.