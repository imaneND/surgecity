-- Cube analytique (Spark SQL) : demande par arrondissement x heure x jour x pluie
-- Vues attendues : demand (gold), zones (silver), weather (silver)
WITH base AS (
  SELECT
    z.borough                                    AS borough,
    hour(d.slot_start)                           AS hour,
    dayofweek(d.slot_start)                      AS dow,
    CASE WHEN COALESCE(w.precipitation, 0) > 0 THEN 'pluie' ELSE 'sec' END AS weather,
    d.demand                                     AS demand
  FROM demand d
  JOIN zones z ON z.zone = d.zone
  LEFT JOIN weather w ON w.hour_ts = date_trunc('hour', d.slot_start)
)
SELECT
  borough, hour, dow, weather,
  SUM(demand)                  AS total_trips,
  ROUND(AVG(demand), 3)        AS avg_trips_per_slot,
  COUNT(*)                     AS nb_slots,
  grouping_id()               AS grouping_level
FROM base
GROUP BY CUBE (borough, hour, dow, weather)
