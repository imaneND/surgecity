#!/bin/bash
# Initialise la base "exploitation" (source du CDC). Exécuté une seule fois au premier démarrage.
# Le mot de passe du compte Debezium vient de l'environnement (.env) : rien en dur dans Git.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<SQL
-- Base "exploitation" simulée : SOURCE du CDC (Debezium). Contient des données personnelles
-- SIMULÉES, traitées comme réelles (voir governance/registre_traitements.md).
CREATE TABLE drivers (
    driver_id    BIGSERIAL PRIMARY KEY,
    full_name    TEXT NOT NULL,
    email        TEXT NOT NULL,
    phone        TEXT,
    licence_no   TEXT NOT NULL,
    home_zone    INT  NOT NULL CHECK (home_zone BETWEEN 1 AND 263),
    status       TEXT NOT NULL DEFAULT 'available',
    created_at   TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE passengers (
    passenger_id BIGSERIAL PRIMARY KEY,
    full_name    TEXT NOT NULL,
    email        TEXT NOT NULL,
    phone        TEXT,
    birth_year   INT,
    created_at   TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE bookings (
    booking_id       BIGSERIAL PRIMARY KEY,
    passenger_id     BIGINT NOT NULL REFERENCES passengers(passenger_id) ON DELETE CASCADE,
    driver_id        BIGINT REFERENCES drivers(driver_id),
    pickup_zone      INT NOT NULL,
    dropoff_zone     INT NOT NULL,
    requested_at     TIMESTAMP NOT NULL DEFAULT now(),
    status           TEXT NOT NULL DEFAULT 'requested',  -- requested|assigned|completed|cancelled
    surge_multiplier NUMERIC(4,2) NOT NULL DEFAULT 1.0,
    fare_estimate    NUMERIC(8,2),
    updated_at       TIMESTAMP NOT NULL DEFAULT now()
);

-- Compte dédié à Debezium : droit de réplication + lecture seule (moindre privilège)
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD '${DEBEZIUM_DB_PASSWORD}';
GRANT SELECT ON drivers, passengers, bookings TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;

-- Publication logique pour pgoutput (créée ici : pas de droits propriétaire requis côté Debezium)
CREATE PUBLICATION dbz_publication FOR TABLE drivers, passengers, bookings;
SQL
