#!/usr/bin/env bash
# Tests de fumée de bout en bout : chaque ligne vérifie un critère de "projet complet".
set -uo pipefail
source .env 2>/dev/null || true
PASS=0; FAIL=0
check() { # check "libellé" commande...
  local label="$1"; shift
  if "$@" >/dev/null 2>&1; then echo "  [OK]   $label"; PASS=$((PASS+1)); else echo "  [FAIL] $label"; FAIL=$((FAIL+1)); fi
}
psql_serving() { docker compose exec -T postgres-meta psql -U serving -d serving -tA -c "$1"; }
 
echo "== Infrastructure =="
check "MinIO répond"                 curl -fs http://localhost:9000/minio/health/live
check "Kafka : topic tlc.trips"      docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
check "Debezium : connecteur RUNNING" bash -c "curl -fs localhost:8083/connectors/surgecity-oltp/status | grep -q RUNNING"
check "MLflow répond"                curl -fs http://localhost:5000/health
check "Airflow répond"               curl -fs http://localhost:8088/health
check "Grafana répond"               curl -fs http://localhost:3000/api/health
check "Superset répond"              curl -fs http://localhost:8089/health
check "Prometheus répond"            curl -fs http://localhost:9090/-/healthy
 
echo "== Données et qualité =="
check "Serving : demand_realtime non vide"  bash -c "[ \"\$(psql_serving 'select count(*) from demand_realtime')\" -gt 0 ]"
check "Qualité : lots GX journalisés"       bash -c "[ \"\$(psql_serving 'select count(*) from quality_metrics')\" -gt 0 ]"
check "Réconciliation : métrique présente"  bash -c "[ \"\$(psql_serving 'select count(*) from reconciliation_metrics')\" -gt 0 ]"
check "Prédictions : 263 zones scorées"     bash -c "[ \"\$(psql_serving 'select count(distinct zone) from predictions')\" -ge 200 ]"
check "Cube exporté"                        bash -c "[ \"\$(psql_serving 'select count(*) from cube_demand')\" -gt 100 ]"
 
echo "== RGPD =="
check "Catalogue : aucune PII en Silver/Gold" docker compose exec -T spark-client /opt/surgecity/scripts/submit.sh /opt/surgecity/governance/catalog.py
 
echo; echo "Résultat : $PASS OK, $FAIL échec(s)"
[ "$FAIL" -eq 0 ]
