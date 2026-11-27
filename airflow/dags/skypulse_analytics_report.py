"""Runs the period analytics queries every time Gold is refreshed and saves a report.

Triggered by the `gold` asset (data-aware scheduling), not by a clock.
Output: reports/kpi_<timestamp>.md (readable in the repo / shown in the demo).
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

from airflow.sdk import DAG, Asset, task

from skypulse_common import DEFAULT_ARGS, REPORTS_DIR, trino_query

QUERIES = {
    "KPIs by period": """
        SELECT period, flights, aircraft, airlines, landed, lost_signal_pct, avg_duration_min, morocco_flights
        FROM iceberg.gold.kpi_periods ORDER BY sort_order""",
    "Airspace load, last 6 hours (aircraft per region)": """
        SELECT hour_ts, region, aircraft, airborne_aircraft, avg_airborne_altitude_ft
        FROM iceberg.gold.traffic_hourly
        WHERE hour_ts > (SELECT max(hour_ts) FROM iceberg.gold.traffic_hourly) - INTERVAL '6' HOUR
        ORDER BY hour_ts DESC, aircraft DESC""",
    "Busiest Moroccan airports, last 7 days": """
        SELECT airport, airport_name, city, sum(departures) AS departures, sum(arrivals) AS arrivals
        FROM iceberg.gold.airport_daily
        WHERE country = 'MA' AND day > current_date - INTERVAL '7' DAY
        GROUP BY 1, 2, 3 ORDER BY departures + arrivals DESC LIMIT 10""",
    "Top airlines, last 24 hours": """
        SELECT airline_icao, airline_name, sum(flights) AS flights, round(avg(avg_duration_min), 1) AS avg_min
        FROM iceberg.gold.airline_daily
        WHERE day >= current_date - INTERVAL '1' DAY
        GROUP BY 1, 2 ORDER BY flights DESC LIMIT 10""",
    "Morocco daily summary, last 30 days": """
        SELECT * FROM iceberg.gold.morocco_daily
        WHERE day > current_date - INTERVAL '30' DAY ORDER BY day DESC""",
    "Emergency squawks": """
        SELECT icao24, callsign, squawk, meaning, first_seen, last_region
        FROM iceberg.gold.emergency_events ORDER BY first_seen DESC LIMIT 10""",
}

with DAG(
    dag_id="skypulse_analytics_report",
    description="Period analytics over Gold (1h / 24h / 7d / 30d) written to reports/",
    schedule=[Asset("trino://trino:8080/iceberg/gold")],
    start_date=datetime(2026, 11, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["skypulse", "analytics"],
) as dag:

    @task
    def build_report() -> str:
        now = datetime.now(timezone.utc)
        lines = [f"# SkyPulse analytics report - {now:%Y-%m-%d %H:%M} UTC", ""]
        for title, sql in QUERIES.items():
            rows, cols = trino_query(sql, with_columns=True)
            lines += [f"## {title}", "", "| " + " | ".join(cols) + " |",
                      "|" + "---|" * len(cols)]
            lines += ["| " + " | ".join("" if v is None else str(v) for v in r) + " |" for r in rows]
            lines.append("")
        os.makedirs(REPORTS_DIR, exist_ok=True)
        path = os.path.join(REPORTS_DIR, f"kpi_{now:%Y%m%d_%H%M}.md")
        with open(path, "w") as f:
            f.write("\n".join(lines))
        with open(os.path.join(REPORTS_DIR, "latest.md"), "w") as f:
            f.write("\n".join(lines))
        return path

    build_report()
