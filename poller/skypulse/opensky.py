"""OpenSky Network REST client and state-vector parsing.

API docs: https://openskynetwork.github.io/opensky-api/rest.html
`GET /states/all?lamin&lomin&lamax&lomax` returns
  {"time": <epoch s>, "states": [[icao24, callsign, origin_country, time_position,
     last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track,
     vertical_rate, sensors, geo_altitude, squawk, spi, position_source, (category)], ...]}
Authenticated accounts use the OAuth2 client-credentials flow.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass

import requests

from .config import BBox

log = logging.getLogger(__name__)

API_URL = "https://opensky-network.org/api/states/all"
TOKEN_URL = ("https://auth.opensky-network.org/auth/realms/opensky-network/"
             "protocol/openid-connect/token")


@dataclass(frozen=True)
class StateVector:
    icao24: str
    callsign: str | None
    origin_country: str | None
    time_position: int | None
    last_contact: int
    longitude: float | None
    latitude: float | None
    baro_altitude: float | None
    on_ground: bool
    velocity: float | None
    true_track: float | None
    vertical_rate: float | None
    geo_altitude: float | None
    squawk: str | None
    position_source: int | None

    @property
    def has_position(self) -> bool:
        return self.latitude is not None and self.longitude is not None


def parse_states(payload: dict) -> list[StateVector]:
    """Convert the raw OpenSky JSON payload into StateVectors (skips malformed rows)."""
    out: list[StateVector] = []
    for row in payload.get("states") or []:
        try:
            callsign = (row[1] or "").strip() or None
            out.append(StateVector(
                icao24=row[0].strip().lower(),
                callsign=callsign,
                origin_country=row[2],
                time_position=row[3],
                last_contact=int(row[4]),
                longitude=row[5],
                latitude=row[6],
                baro_altitude=row[7],
                on_ground=bool(row[8]),
                velocity=row[9],
                true_track=row[10],
                vertical_rate=row[11],
                geo_altitude=row[13],
                squawk=row[14],
                position_source=row[16] if len(row) > 16 else None,
            ))
        except (IndexError, TypeError, ValueError, AttributeError) as exc:
            log.debug("skipping malformed state %r: %s", row, exc)
    return out


class OpenSkyClient:
    def __init__(self, client_id: str = "", client_secret: str = "", timeout: float = 30):
        self.client_id, self.client_secret, self.timeout = client_id, client_secret, timeout
        self._token: str | None = None
        self._token_expiry = 0.0
        self.session = requests.Session()

    def _auth_headers(self) -> dict:
        if not self.client_id:
            return {}  # anonymous: ~400 credits/day, 10 s resolution
        if not self._token or time.time() > self._token_expiry - 60:
            r = self.session.post(TOKEN_URL, data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            }, timeout=self.timeout)
            r.raise_for_status()
            body = r.json()
            self._token = body["access_token"]
            self._token_expiry = time.time() + int(body.get("expires_in", 1800))
        return {"Authorization": f"Bearer {self._token}"}

    def fetch_states(self, bbox: BBox) -> dict:
        """Return the raw JSON payload (kept raw so it can be archived and replayed)."""
        params = {"lamin": bbox.lamin, "lomin": bbox.lomin, "lamax": bbox.lamax, "lomax": bbox.lomax}
        r = self.session.get(API_URL, params=params, headers=self._auth_headers(), timeout=self.timeout)
        if r.status_code == 429:
            retry = r.headers.get("X-Rate-Limit-Retry-After-Seconds", "?")
            raise RuntimeError(f"OpenSky rate limit reached, retry after {retry}s")
        r.raise_for_status()
        remaining = r.headers.get("X-Rate-Limit-Remaining")
        if remaining is not None:
            log.info("OpenSky credits remaining today: %s", remaining)
            from . import metrics
            metrics.CREDITS.set(float(remaining))
        return r.json()
