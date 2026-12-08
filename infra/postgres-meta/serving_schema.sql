-- Couche de service (Lambda) : tables lues par Grafana (temps réel) et Superset (BI)
SET ROLE serving;

CREATE TABLE demand_realtime (  -- alimentée par le chemin speed (upsert idempotent)
  zone INT NOT NULL, slot_start TIMESTAMP NOT NULL,
  demand INT NOT NULL, avg_fare DOUBLE PRECISION,
  PRIMARY KEY (zone, slot_start)
);

CREATE TABLE predictions (  -- alimentée par score_latest (toutes les 15 min)
  zone INT NOT NULL, slot_start TIMESTAMP NOT NULL, target_slot TIMESTAMP NOT NULL,
  pred_demand DOUBLE PRECISION, tension_prob DOUBLE PRECISION,
  tension_flag BOOLEAN, surge_multiplier DOUBLE PRECISION,
  scored_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (zone, target_slot)
);

CREATE TABLE quality_metrics (  -- un enregistrement par lot contrôlé par Great Expectations
  ts TIMESTAMPTZ DEFAULT now(), pipeline TEXT, dataset TEXT, batch_id BIGINT,
  rows_in INT, rows_valid INT, rows_rejected INT, ge_success BOOLEAN, ge_success_pct DOUBLE PRECISION
);

CREATE TABLE reconciliation_metrics (  -- cohérence batch/speed sur les créneaux communs
  ts TIMESTAMPTZ DEFAULT now(), overlap_slots BIGINT, mean_abs_diff DOUBLE PRECISION
);

RESET ROLE;

-- Lecture seule pour les analystes (Superset)
GRANT CONNECT ON DATABASE serving TO analyst_ro;
GRANT USAGE ON SCHEMA public TO analyst_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE serving IN SCHEMA public GRANT SELECT ON TABLES TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO analyst_ro;
