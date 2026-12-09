"""Catalogue de métadonnées + contrôle RGPD automatique (rôle C).
 
python governance/catalog.py            # lit les schémas Delta réels -> docs/DATA_CATALOG.md
Échoue (code 1) si une colonne d'identité claire se retrouve en Silver/Gold.
"""
 
import json
import sys
from pathlib import Path
 
import yaml
 
BANNED = {"full_name", "email", "phone", "licence_no", "passenger_id", "driver_id", "birth_year"}
ROOT = Path(__file__).resolve().parent.parent
 
 
def find_pii_columns(layer: str, columns: list[str]) -> list[str]:
    """Colonnes d'identité interdites en Silver et Gold (Bronze CDC est une zone restreinte)."""
    if layer not in ("silver", "gold"):
        return []
    return sorted(BANNED.intersection(c.lower() for c in columns))
 
 
def load_dictionary() -> list[dict]:
    return yaml.safe_load((ROOT / "governance" / "data_dictionary.yml").read_text())["tables"]
 
 
def main() -> int:
    from surgecity.config import path
    from surgecity.spark_session import get_spark
 
    spark = get_spark("catalog")
    entries, violations, missing = [], [], []
    for t in load_dictionary():
        try:
            schema = spark.read.format("delta").load(path(t["layer"], t["table"])).schema
        except Exception:
            missing.append(f"{t['layer']}.{t['table']}")
            continue
        cols = [f.name for f in schema.fields]
        bad = find_pii_columns(t["layer"], cols)
        if bad:
            violations.append((f"{t['layer']}.{t['table']}", bad))
        entries.append({**t, "columns": [{"name": f.name, "type": f.dataType.simpleString()} for f in schema.fields]})
 
    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "governance" / "catalog.json").write_text(json.dumps(entries, indent=2, ensure_ascii=False))
    lines = [
        "# Catalogue de données SurgeCity (généré)\n",
        "| Couche | Table | Propriétaire | PII | Rétention (j) | Colonnes |",
        "|---|---|---|---|---|---|",
    ]
    for e in entries:
        lines.append(
            f"| {e['layer']} | {e['table']} | {e['owner']} | {e['pii']} | {e['retention_days']} | {len(e['columns'])} |"
        )
    (ROOT / "docs" / "DATA_CATALOG.md").write_text("\n".join(lines) + "\n")
 
    print(f"{len(entries)} tables cataloguées ; non produites : {missing or 'aucune'}")
    if violations:
        print("VIOLATION RGPD :", violations, file=sys.stderr)
        return 1
    return 0
 
 
if __name__ == "__main__":
    sys.exit(main())
