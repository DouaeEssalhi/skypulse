-- Follow one flight through the CDC pipeline: every version captured in Bronze,
-- and the single current version kept in Silver.
WITH one AS (
    SELECT flight_id FROM iceberg.silver.flights WHERE status = 'LANDED' AND departure_country = 'MA' LIMIT 1
)
SELECT 'bronze' AS layer, __op AS op, __lsn AS lsn, status, departure_airport, arrival_airport, landed_at
FROM iceberg.bronze.flights WHERE flight_id = (SELECT flight_id FROM one)
UNION ALL
SELECT 'silver', NULL, NULL, status, departure_airport, arrival_airport, landed_at
FROM iceberg.silver.flights WHERE flight_id = (SELECT flight_id FROM one)
ORDER BY layer, lsn;

-- Trajectory of one aircraft reconstructed from the CDC log (Postgres only keeps the last position)
SELECT position_ts, latitude, longitude, altitude_ft, speed_kmh, region
FROM iceberg.silver.positions
WHERE icao24 = (SELECT icao24 FROM iceberg.silver.positions WHERE region = 'Morocco' LIMIT 1)
ORDER BY position_ts;

-- Reconciliation: OLTP (via the read replica) vs. lakehouse
SELECT (SELECT count(*) FROM postgres.public.flights)  AS flights_in_postgres,
       (SELECT count(*) FROM iceberg.silver.flights)   AS flights_in_silver;
