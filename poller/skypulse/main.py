"""SkyPulse poller entry point.

Modes (POLLER_MODE):
  live      poll the OpenSky API every POLL_INTERVAL_SECONDS; every raw response is archived
            to DATA_DIR/raw/YYYY-MM-DD/<epoch>.json.gz so it can be replayed later
  replay    re-apply archived responses in time order, REPLAY_SPEED times faster than real time
  simulate  synthetic traffic in the OpenSky format (offline testing only)
"""
from __future__ import annotations

import glob
import gzip
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone

import psycopg

from . import db
from . import metrics as m
from .config import Config
from .geo import AirportIndex
from .opensky import OpenSkyClient, parse_states
from .reference import load_reference
from .simulator import Simulator
from .tracker import Tracker

log = logging.getLogger("skypulse.poller")
_running = True


def _stop(*_):
    global _running
    _running = False
    log.info("shutdown requested")


def archive(data_dir: str, payload: dict) -> str:
    t = int(payload.get("time") or time.time())
    day = datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")
    path = os.path.join(data_dir, "raw", day, f"{t}.json.gz")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt") as f:
        json.dump(payload, f)
    return path


def connect(dsn: str, attempts: int = 60) -> psycopg.Connection:
    for i in range(attempts):
        try:
            return psycopg.connect(dsn)
        except psycopg.OperationalError as exc:
            log.info("waiting for postgres (%s/%s): %s", i + 1, attempts, exc)
            time.sleep(2)
    raise SystemExit("postgres unreachable")


def process(conn, tracker: Tracker, payload: dict) -> None:
    states = parse_states(payload)
    cs = tracker.apply(int(payload["time"]), states)
    try:
        with m.APPLY_SECONDS.time():
            db.apply_changes(conn, cs)
    except Exception:
        m.SNAPSHOTS.labels("error").inc()
        # The transaction rolled back: resync in-memory state with what the DB really holds.
        if not conn.closed:
            tracker.restore(*db.load_state(conn))
        raise
    m.SNAPSHOTS.labels("ok").inc()
    m.AIRCRAFT.set(len(states))
    m.OPEN_FLIGHTS.set(len(tracker.open_flights))
    m.LAST_SNAPSHOT.set(time.time())
    m.CHANGES.labels("upsert").inc(len(cs.upserts))
    m.CHANGES.labels("delete").inc(len(cs.deletes))
    m.CHANGES.labels("flight_open").inc(len(cs.new_flights))
    m.CHANGES.labels("flight_close").inc(len(cs.closed_flights))
    log.info("snapshot t=%s aircraft=%d -> %s", payload["time"], len(states), cs.summary())


def run(cfg: Config) -> None:
    m.start(int(os.environ.get("METRICS_PORT", "8000")))
    conn = connect(cfg.pg_dsn)
    airports = load_reference(conn, cfg.data_dir, cfg.load_aircraft_db)
    tracker = Tracker(AirportIndex(airports), cfg.stale_after_seconds)
    tracker.restore(*db.load_state(conn))
    log.info("mode=%s bbox=%s airports=%d restored_positions=%d open_flights=%d", cfg.mode, cfg.bbox,
             len(airports), len(tracker.known), len(tracker.open_flights))

    if cfg.mode == "live":
        client = OpenSkyClient(cfg.opensky_client_id, cfg.opensky_client_secret)
        while _running:
            started = time.time()
            try:
                payload = client.fetch_states(cfg.bbox)
                archive(cfg.data_dir, payload)
                process(conn, tracker, payload)
            except Exception as exc:          # keep polling through transient API/DB errors
                m.SNAPSHOTS.labels("error").inc()
                log.error("poll failed: %s", exc)
                if conn.closed:
                    conn = connect(cfg.pg_dsn)
            _sleep(cfg.poll_interval - (time.time() - started))

    elif cfg.mode == "replay":
        files = sorted(glob.glob(os.path.join(cfg.data_dir, "raw", "*", "*.json.gz")),
                       key=lambda p: int(os.path.basename(p).split(".")[0]))
        if not files:
            raise SystemExit(f"no archived snapshots under {cfg.data_dir}/raw")
        prev_t = None
        for path in files:
            if not _running:
                break
            with gzip.open(path, "rt") as f:
                payload = json.load(f)
            if prev_t is not None:
                _sleep((payload["time"] - prev_t) / cfg.replay_speed)
            prev_t = payload["time"]
            process(conn, tracker, payload)
        log.info("replay finished (%d snapshots)", len(files))

    elif cfg.mode == "simulate":
        in_box = [a for a in airports if cfg.bbox.contains(a.lat, a.lon)]
        sim = Simulator(in_box, cfg.sim_aircraft, int(time.time()) - int(cfg.poll_interval))
        while _running:
            # Simulated clock advances by poll_interval; wall clock waits poll_interval / SIM_SPEED
            # (SIM_SPEED=1 keeps simulated timestamps aligned with real time).
            process(conn, tracker, sim.step(cfg.poll_interval))
            _sleep(cfg.poll_interval / cfg.sim_speed)
    else:
        raise SystemExit(f"unknown POLLER_MODE {cfg.mode!r}")


def _sleep(seconds: float) -> None:
    end = time.time() + max(0.0, seconds)
    while _running and time.time() < end:
        time.sleep(min(1.0, end - time.time()))


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    run(Config.from_env())


if __name__ == "__main__":
    main()
