"""Prometheus metrics exposed by the poller on :8000/metrics (scraped by Prometheus)."""
from prometheus_client import Counter, Gauge, Histogram, start_http_server

SNAPSHOTS = Counter("skypulse_poller_snapshots_total", "Snapshots processed", ["status"])
AIRCRAFT = Gauge("skypulse_poller_aircraft", "Aircraft with a position in the last snapshot")
CHANGES = Counter("skypulse_poller_changes_total", "OLTP writes produced (= CDC events)", ["kind"])
OPEN_FLIGHTS = Gauge("skypulse_poller_open_flights", "Flights currently AIRBORNE")
APPLY_SECONDS = Histogram("skypulse_poller_apply_seconds", "Time to write one snapshot to PostgreSQL",
                          buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10))
LAST_SNAPSHOT = Gauge("skypulse_poller_last_snapshot_timestamp_seconds", "Unix time of the last applied snapshot")
CREDITS = Gauge("skypulse_poller_opensky_credits_remaining", "OpenSky API credits left today (live mode)")


def start(port: int = 8000) -> None:
    start_http_server(port)
