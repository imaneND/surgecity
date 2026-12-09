"""Minimisation de la durée de conservation (rôle C) : purge selon retention_days du dictionnaire.
 
retention_purge.py                      # simulation : affiche ce qui serait supprimé
retention_purge.py --apply              # supprime réellement
retention_purge.py --only quarantine.trips_speed --days-override 0 --apply   # démonstration ciblée
"""
 
import argparse
 
from delta.tables import DeltaTable
from pyspark.sql import functions as F
 
from governance.catalog import load_dictionary
from surgecity.config import path
from surgecity.spark_session import get_spark
 
TIME_COL = {"bronze": "ingested_at", "quarantine": "quarantined_at"}
 
 
def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="supprime réellement (sinon simulation)")
    ap.add_argument("--only", help="limiter à une table, ex. quarantine.trips_speed")
    ap.add_argument("--days-override", type=int, help="remplace retention_days (démonstration)")
    a = ap.parse_args()
 
    spark = get_spark("retention-purge")
    for t in load_dictionary():
        name = f"{t['layer']}.{t['table']}"
        col = TIME_COL.get(t["layer"])
        target = path(t["layer"], t["table"])
        if (a.only and a.only != name) or col is None or not DeltaTable.isDeltaTable(spark, target):
            continue
        tbl = DeltaTable.forPath(spark, target)
        if col not in tbl.toDF().columns:
            continue
        days = a.days_override if a.days_override is not None else t["retention_days"]
        expired = F.col(col) < F.expr(f"current_timestamp() - INTERVAL {days} DAYS")
        n = tbl.toDF().filter(expired).count()
        print(f"[purge] {name} : {n} lignes plus vieilles que {days} j ({'SUPPRIMÉES' if a.apply else 'simulation'})")
        if a.apply and n:
            tbl.delete(expired)
            tbl.vacuum(168)
 
 
if __name__ == "__main__":
    main()
