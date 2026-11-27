"""Runtime configuration, read from environment variables (see .env.example)."""
from __future__ import annotations

import os
from dataclasses import dataclass


def _f(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class BBox:
    lamin: float
    lomin: float
    lamax: float
    lomax: float

    def contains(self, lat: float, lon: float) -> bool:
        return self.lamin <= lat <= self.lamax and self.lomin <= lon <= self.lomax


@dataclass(frozen=True)
class Config:
    mode: str
    pg_dsn: str
    bbox: BBox
    poll_interval: float
    replay_speed: float
    sim_aircraft: int
    sim_speed: float
    data_dir: str
    opensky_client_id: str
    opensky_client_secret: str
    stale_after_seconds: int
    load_aircraft_db: bool

    @staticmethod
    def from_env() -> "Config":
        e = os.environ
        dsn = e.get("PG_DSN") or (
            f"host={e.get('PGHOST', 'pg-primary')} port={e.get('PGPORT', '5432')} "
            f"dbname={e.get('POSTGRES_DB', 'skypulse')} user={e.get('POSTGRES_USER', 'skypulse')} "
            f"password={e.get('POSTGRES_PASSWORD', 'skypulse')}"
        )
        return Config(
            mode=e.get("POLLER_MODE", "simulate").lower(),
            pg_dsn=dsn,
            bbox=BBox(_f("BBOX_LAMIN", 20), _f("BBOX_LOMIN", -20), _f("BBOX_LAMAX", 60), _f("BBOX_LOMAX", 40)),
            poll_interval=_f("POLL_INTERVAL_SECONDS", 90),
            replay_speed=_f("REPLAY_SPEED", 10),
            sim_aircraft=int(e.get("SIM_AIRCRAFT", 300)),
            sim_speed=_f("SIM_SPEED", 1),
            data_dir=e.get("DATA_DIR", "/data"),
            opensky_client_id=e.get("OPENSKY_CLIENT_ID", ""),
            opensky_client_secret=e.get("OPENSKY_CLIENT_SECRET", ""),
            stale_after_seconds=int(e.get("STALE_AFTER_SECONDS", 900)),
            load_aircraft_db=e.get("LOAD_AIRCRAFT_DB", "false").lower() == "true",
        )
