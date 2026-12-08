"""Simulateur de flux (rôle A) : rejoue un mois de courses TLC réelles en temps accéléré.

  --sink nifi   : POST HTTP par lots (NDJSON) vers NiFi ListenHTTP -> PublishKafka  [chemin officiel]
  --sink kafka  : publie directement dans Kafka (secours / tests de charge)
  --sink stdout : affiche (tests, sans infrastructure)

Le temps d'événement est conservé (pickup datetime) ; --speed 3600 = 1 h simulée par seconde.
--dirty-rate injecte des lignes invalides, --dup-rate des doublons : ils servent à
démontrer Great Expectations, la quarantaine et la déduplication.
"""

import argparse
import json
import os
import random
import sys
import time

import pandas as pd
import pyarrow.parquet as pq

COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]


def load_month(path: str, month: str) -> pd.DataFrame:
    """Lit le Parquet, ne garde que le mois demandé et trie par heure de prise en charge."""
    df = pq.read_table(path, columns=COLUMNS).to_pandas()
    ts = pd.to_datetime(df["tpep_pickup_datetime"])
    df = df[ts.dt.strftime("%Y-%m") == month].copy()
    return df.sort_values("tpep_pickup_datetime").reset_index(drop=True)


def target_wall_time(start_wall: float, first_event: pd.Timestamp, event: pd.Timestamp, speed: float) -> float:
    """Instant réel (epoch) auquel l'événement doit être émis."""
    return start_wall + (event - first_event).total_seconds() / speed


def make_dirty(rec: dict, rng: random.Random) -> dict:
    kind = rng.choice(["neg_distance", "time_travel", "bad_zone", "neg_fare"])
    if kind == "neg_distance":
        rec["trip_distance"] = -abs(rec["trip_distance"] or 1.0)
    elif kind == "time_travel":
        rec["tpep_dropoff_datetime"] = rec["tpep_pickup_datetime"]
    elif kind == "bad_zone":
        rec["PULocationID"] = 999
    else:
        rec["fare_amount"] = -10.0
    return rec


def to_records(chunk: pd.DataFrame, dirty_rate: float, dup_rate: float, rng: random.Random) -> list[str]:
    out = []
    for rec in json.loads(chunk.to_json(orient="records", date_format="iso")):
        if rng.random() < dirty_rate:
            rec = make_dirty(rec, rng)
        out.append(json.dumps(rec))
        if rng.random() < dup_rate:
            out.append(json.dumps(rec))
    return out


def make_sink(kind: str, url: str, bootstrap: str, topic: str):
    if kind == "stdout":
        return lambda lines: print("\n".join(lines))
    if kind == "nifi":
        import requests

        session = requests.Session()

        def send(lines):  # un lot NDJSON = un FlowFile ; PublishKafka le découpe (demarcator \n)
            r = session.post(url, data="\n".join(lines).encode(), headers={"Content-Type": "text/plain"}, timeout=30)
            r.raise_for_status()

        return send
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50, "compression.type": "lz4"})

    def send_kafka(lines):
        for line in lines:
            producer.produce(topic, line.encode())
        producer.poll(0)
        producer.flush()

    return send_kafka


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", required=True, help="ex. 2025-11")
    ap.add_argument("--file", default=None)
    ap.add_argument("--speed", type=float, default=3600.0)
    ap.add_argument("--batch-size", type=int, default=500)
    ap.add_argument("--limit", type=int, default=0, help="0 = tout le mois")
    ap.add_argument("--sink", choices=["nifi", "kafka", "stdout"], default="nifi")
    ap.add_argument("--nifi-url", default=os.getenv("NIFI_URL", "http://nifi:8081/trips"))
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--topic", default="tlc.trips")
    ap.add_argument("--dirty-rate", type=float, default=0.01)
    ap.add_argument("--dup-rate", type=float, default=0.005)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args(argv)

    path = a.file or f"/opt/surgecity/data/raw/tlc/yellow/yellow_tripdata_{a.month}.parquet"
    df = load_month(path, a.month)
    if a.limit:
        df = df.head(a.limit)
    if df.empty:
        print(f"Aucune course pour {a.month} dans {path}", file=sys.stderr)
        return 1

    rng = random.Random(a.seed)
    send = make_sink(a.sink, a.nifi_url, a.bootstrap, a.topic)
    first = pd.to_datetime(df["tpep_pickup_datetime"].iloc[0])
    start_wall, sent = time.time(), 0
    print(f"[replay] {len(df):,} courses, vitesse x{a.speed:g}, sink={a.sink}", file=sys.stderr)

    for i in range(0, len(df), a.batch_size):
        chunk = df.iloc[i : i + a.batch_size]
        due = target_wall_time(start_wall, first, pd.to_datetime(chunk["tpep_pickup_datetime"].iloc[-1]), a.speed)
        delay = due - time.time()
        if delay > 0:
            time.sleep(delay)
        lines = to_records(chunk, a.dirty_rate, a.dup_rate, rng)
        send(lines)
        sent += len(lines)
        if (i // a.batch_size) % 20 == 0:
            print(f"[replay] {sent:,} messages envoyés", file=sys.stderr)
    print(f"[replay] terminé : {sent:,} messages", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
