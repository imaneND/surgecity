"""Générateur OLTP (rôle A) : alimente PostgreSQL ; Debezium capte chaque changement (CDC).

--seed      crée chauffeurs et passagers (une fois)
--stream    insère en continu des réservations et fait évoluer leur statut
--erase N   supprime N passagers (démo du droit à l'effacement RGPD)
"""

import argparse
import os
import random
import time

import psycopg2
from faker import Faker

fake = Faker("fr_FR")


def connect():
    return psycopg2.connect(
        host=os.getenv("OLTP_HOST", "postgres-oltp"),
        dbname=os.getenv("OLTP_DB", "surgecity_oltp"),
        user=os.getenv("OLTP_USER", "surgecity"),
        password=os.getenv("OLTP_PASSWORD", "change-me-oltp"),
    )


def seed(n_drivers: int, n_passengers: int) -> None:
    with connect() as conn, conn.cursor() as cur:
        for _ in range(n_drivers):
            cur.execute(
                "INSERT INTO drivers (full_name,email,phone,licence_no,home_zone) VALUES (%s,%s,%s,%s,%s)",
                (fake.name(), fake.email(), fake.phone_number(), fake.bothify("TLC-#######"), random.randint(1, 263)),
            )
        for _ in range(n_passengers):
            cur.execute(
                "INSERT INTO passengers (full_name,email,phone,birth_year) VALUES (%s,%s,%s,%s)",
                (fake.name(), fake.email(), fake.phone_number(), random.randint(1950, 2007)),
            )
    print(f"[generator] {n_drivers} chauffeurs, {n_passengers} passagers créés")


def stream(rate: float, max_events: int) -> None:
    """~`rate` événements/s : 60 % nouvelles réservations, 40 % changements de statut."""
    with connect() as conn:
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute("SELECT passenger_id FROM passengers")
        pax = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT driver_id FROM drivers")
        drv = [r[0] for r in cur.fetchall()]
        n = 0
        while max_events == 0 or n < max_events:
            if random.random() < 0.6 or n < 10:
                cur.execute(
                    "INSERT INTO bookings (passenger_id,pickup_zone,dropoff_zone,fare_estimate,surge_multiplier) "
                    "VALUES (%s,%s,%s,%s,%s)",
                    (
                        random.choice(pax),
                        random.randint(1, 263),
                        random.randint(1, 263),
                        round(random.uniform(8, 80), 2),
                        random.choice([1.0, 1.0, 1.0, 1.2, 1.5, 2.0]),
                    ),
                )
            else:
                new = random.choices(["assigned", "completed", "cancelled"], [3, 5, 2])[0]
                cur.execute(
                    "UPDATE bookings SET status=%s, driver_id=%s, updated_at=now() WHERE booking_id = "
                    "(SELECT booking_id FROM bookings WHERE status IN ('requested','assigned') ORDER BY random() LIMIT 1)",
                    (new, random.choice(drv)),
                )
            n += 1
            time.sleep(1.0 / rate)


def erase(n: int) -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "DELETE FROM passengers WHERE passenger_id IN "
            "(SELECT passenger_id FROM passengers ORDER BY random() LIMIT %s) RETURNING passenger_id",
            (n,),
        )
        print("[generator] passagers supprimés (droit à l'effacement) :", [r[0] for r in cur.fetchall()])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", action="store_true")
    ap.add_argument("--drivers", type=int, default=2000)
    ap.add_argument("--passengers", type=int, default=20000)
    ap.add_argument("--stream", action="store_true")
    ap.add_argument("--rate", type=float, default=20.0)
    ap.add_argument("--max-events", type=int, default=0)
    ap.add_argument("--erase", type=int, default=0)
    a = ap.parse_args()
    if a.seed:
        seed(a.drivers, a.passengers)
    if a.erase:
        erase(a.erase)
    if a.stream:
        stream(a.rate, a.max_events)
