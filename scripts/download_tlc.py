"""Télécharge les fichiers TLC Yellow Taxi (Parquet) : python scripts/download_tlc.py --start 2025-01 --end 2025-11"""

import argparse
import pathlib
import sys

import pandas as pd
import requests
from tqdm import tqdm

BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", default="data/raw/tlc/yellow")
    a = ap.parse_args()
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    failed = []
    for p in pd.period_range(a.start, a.end, freq="M"):
        name = f"yellow_tripdata_{p.strftime('%Y-%m')}.parquet"
        dest = out / name
        if dest.exists() and dest.stat().st_size > 1_000_000:
            print(f"déjà présent : {name}")
            continue
        r = requests.get(f"{BASE}/{name}", stream=True, timeout=60)
        if r.status_code != 200:
            print(f"INDISPONIBLE ({r.status_code}) : {name}", file=sys.stderr)
            failed.append(name)
            continue
        total = int(r.headers.get("content-length", 0))
        with open(dest, "wb") as f, tqdm(total=total, unit="B", unit_scale=True, desc=name) as bar:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
                bar.update(len(chunk))
    if failed:
        print("Fichiers manquants (mois pas encore publié ?) :", failed, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
