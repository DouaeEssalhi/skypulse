"""Geographic helpers: great-circle distance and a grid index for nearest-airport lookup."""
from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360


def interpolate(lat1: float, lon1: float, lat2: float, lon2: float, f: float) -> tuple[float, float]:
    """Point at fraction f (0..1) along the great circle between two points."""
    p1, l1, p2, l2 = map(math.radians, (lat1, lon1, lat2, lon2))
    d = 2 * math.asin(math.sqrt(math.sin((p2 - p1) / 2) ** 2
                                + math.cos(p1) * math.cos(p2) * math.sin((l2 - l1) / 2) ** 2))
    if d == 0:
        return lat1, lon1
    a = math.sin((1 - f) * d) / math.sin(d)
    b = math.sin(f * d) / math.sin(d)
    x = a * math.cos(p1) * math.cos(l1) + b * math.cos(p2) * math.cos(l2)
    y = a * math.cos(p1) * math.sin(l1) + b * math.cos(p2) * math.sin(l2)
    z = a * math.sin(p1) + b * math.sin(p2)
    return math.degrees(math.atan2(z, math.hypot(x, y))), math.degrees(math.atan2(y, x))


@dataclass(frozen=True)
class Airport:
    ident: str
    name: str
    lat: float
    lon: float
    iso_country: str = ""
    type: str = "medium_airport"


class AirportIndex:
    """Buckets airports into 1x1 degree cells; nearest() only scans the 3x3 neighbourhood."""

    def __init__(self, airports: list[Airport]):
        self.airports = airports
        self._cells: dict[tuple[int, int], list[Airport]] = defaultdict(list)
        for a in airports:
            self._cells[(math.floor(a.lat), math.floor(a.lon))].append(a)

    def nearest(self, lat: float, lon: float, max_km: float = 25.0) -> Airport | None:
        best, best_d = None, max_km
        ci, cj = math.floor(lat), math.floor(lon)
        for di in (-1, 0, 1):
            for dj in (-1, 0, 1):
                for a in self._cells.get((ci + di, cj + dj), ()):
                    d = haversine_km(lat, lon, a.lat, a.lon)
                    if d <= best_d:
                        best, best_d = a, d
        return best
