-- Analytics over different periods of time (Gold layer).
-- Run: docker compose exec -T trino trino < queries/01_analytics_periods.sql

-- 1. Headline KPIs: last 1h / 6h / 24h / 7d / 30d / all time
SELECT period, flights, aircraft, airlines, landed, lost_signal_pct, avg_duration_min, morocco_flights
FROM iceberg.gold.kpi_periods ORDER BY sort_order;

-- 2. Airspace load per region, hour by hour, last 12 hours
SELECT hour_ts, region, aircraft, airborne_aircraft, avg_airborne_altitude_ft
FROM iceberg.gold.traffic_hourly
WHERE hour_ts > current_timestamp - INTERVAL '12' HOUR
ORDER BY hour_ts DESC, aircraft DESC;

-- 3. Morocco: daily summary for the last 30 days
SELECT * FROM iceberg.gold.morocco_daily
WHERE day > current_date - INTERVAL '30' DAY ORDER BY day DESC;

-- 4. Busiest Moroccan airports this week vs. last week
SELECT airport, airport_name, city,
       sum(movements) FILTER (WHERE day >  current_date - INTERVAL '7' DAY)  AS this_week,
       sum(movements) FILTER (WHERE day <= current_date - INTERVAL '7' DAY
                                AND day >  current_date - INTERVAL '14' DAY) AS last_week
FROM iceberg.gold.airport_daily
WHERE country = 'MA'
GROUP BY 1, 2, 3 ORDER BY this_week DESC NULLS LAST LIMIT 10;

-- 5. Top Morocco <-> rest-of-world routes, last 7 days
SELECT route, departure_city, arrival_city, sum(flights) AS flights, round(avg(avg_duration_min), 1) AS avg_min
FROM iceberg.gold.route_daily
WHERE morocco_segment <> 'Other' AND day > current_date - INTERVAL '7' DAY
GROUP BY 1, 2, 3 ORDER BY flights DESC LIMIT 10;

-- 6. Airline ranking for a custom period (edit the dates)
SELECT airline_icao, max(airline_name) AS airline, sum(flights) AS flights, sum(landed) AS landed
FROM iceberg.gold.airline_daily
WHERE day BETWEEN DATE '2026-11-01' AND DATE '2026-12-31'
GROUP BY 1 ORDER BY flights DESC LIMIT 10;
