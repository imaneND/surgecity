"""Vérifie la présence des fichiers sources avant de lancer le pipeline (code retour != 0 sinon)."""
 
import argparse
import os
import sys
 
import pandas as pd
 
ap = argparse.ArgumentParser()
ap.add_argument("--start", required=True)
ap.add_argument("--end", required=True)
ap.add_argument("--root", default=os.getenv("DATA_DIR", "/opt/surgecity/data/raw"))
a = ap.parse_args()
 
missing = [
    f"{a.root}/tlc/yellow/yellow_tripdata_{p.strftime('%Y-%m')}.parquet"
    for p in pd.period_range(a.start, a.end, freq="M")
    if not os.path.exists(f"{a.root}/tlc/yellow/yellow_tripdata_{p.strftime('%Y-%m')}.parquet")
]
missing += [
    f"{a.root}/ref/{n}"
    for n in ("taxi_zone_lookup.csv", "weather_hourly.csv", "calendar.csv")
    if not os.path.exists(f"{a.root}/ref/{n}")
]
if missing:
    print("Fichiers manquants :\n  " + "\n  ".join(missing), file=sys.stderr)
    sys.exit(1)
print("Toutes les sources sont présentes.")
