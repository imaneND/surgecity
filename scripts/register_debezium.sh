#!/usr/bin/env bash
# Enregistre (ou met à jour) le connecteur Debezium. Idempotent.
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CFG="${1:-infra/debezium/surgecity-connector.json}"
# Le JSON versionné ne contient qu'un placeholder : le mot de passe vient de l'environnement (.env)
: "${DEBEZIUM_DB_PASSWORD:?Définir DEBEZIUM_DB_PASSWORD (fichier .env)}"
PAYLOAD=$(python3 - "$CFG" <<'PY'
import json, os, sys
d = json.load(open(sys.argv[1]))
d["config"]["database.password"] = os.environ["DEBEZIUM_DB_PASSWORD"]
print(json.dumps(d["config"]))
PY
)
NAME=$(python3 -c "import json,sys; print(json.load(open('$CFG'))['name'])")
curl -fsS -X PUT -H "Content-Type: application/json" --data "$PAYLOAD" "$CONNECT_URL/connectors/$NAME/config" >/dev/null
echo "Connecteur $NAME enregistré. Statut :"
curl -fsS "$CONNECT_URL/connectors/$NAME/status"; echo
