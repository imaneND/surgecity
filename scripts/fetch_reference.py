"""Référentiels : zones TLC, météo horaire (Open-Meteo, NYC), calendrier des jours fériés.

python scripts/fetch_reference.py --start 2025-01-01 --end 2025-11-30
"""

import argparse
import pathlib

import holidays
import pandas as pd
import requests

ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
METEO_URL = "https://archive-api.open-meteo.com/v1/archive"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", default="data/raw/ref")
    a = ap.parse_args()
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    (out / "taxi_zone_lookup.csv").write_bytes(requests.get(ZONES_URL, timeout=60).content)

    params = {
        "latitude": 40.7128,
        "longitude": -74.0060,
        "start_date": a.start,
        "end_date": a.end,
        "hourly": "temperature_2m,precipitation,wind_speed_10m",
        "timezone": "UTC",
    }
    r = requests.get(METEO_URL, params=params, timeout=120)
    r.raise_for_status()
    pd.DataFrame(r.json()["hourly"]).to_csv(out / "weather_hourly.csv", index=False)

    days = pd.date_range(a.start, a.end, freq="D")
    ny = holidays.US(state="NY", years=sorted({d.year for d in days}))
    pd.DataFrame({"date": days.strftime("%Y-%m-%d"), "is_holiday": [int(d.date() in ny) for d in days]}).to_csv(
        out / "calendar.csv", index=False
    )
    print("Référentiels écrits dans", out)


if __name__ == "__main__":
    main()
