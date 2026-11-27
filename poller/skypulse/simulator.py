"""Offline traffic simulator producing payloads in the exact OpenSky /states/all format.

Used for tests and as a fallback when the live API is unavailable. The real data path
is `live` mode (or `replay` of archived live responses); simulated data is clearly
synthetic and should be labelled as such in demos.

Each simulated aircraft cycles: parked at origin -> taxi/takeoff -> climb -> cruise along
the great circle -> descent -> landed at destination -> parked -> next leg. Routes are
weighted towards Moroccan airports.
"""
from __future__ import annotations

import random
from dataclasses import dataclass

from .geo import Airport, bearing_deg, haversine_km, interpolate

AIRLINES = [  # (ICAO prefix, country, weight)
    ("RAM", "Morocco", 18), ("MAC", "Morocco", 6), ("RYR", "Ireland", 12),
    ("EZY", "United Kingdom", 8), ("AFR", "France", 7), ("TVF", "France", 5),
    ("IBE", "Spain", 5), ("VLG", "Spain", 5), ("TAP", "Portugal", 4), ("DLH", "Germany", 6),
    ("KLM", "Netherlands", 4), ("BAW", "United Kingdom", 4), ("THY", "Turkey", 5),
    ("MSR", "Egypt", 3), ("TAR", "Tunisia", 2), ("DAH", "Algeria", 2), ("ITY", "Italy", 3),
]
CRUISE_ALT_M = (9500, 12000)
CRUISE_SPEED_MS = (210, 250)
CLIMB_RATE = 10.0          # m/s
PARK_SECONDS = (1200, 5400)


@dataclass
class SimAircraft:
    icao24: str
    airline: str
    country: str
    origin: Airport
    dest: Airport
    callsign: str = ""
    phase: str = "parked"          # parked | airborne
    phase_left: float = 0.0        # seconds left parked
    progress_km: float = 0.0
    cruise_alt: float = 11000
    speed: float = 230
    alt: float = 0.0
    emergency: bool = False


class Simulator:
    def __init__(self, airports: list[Airport], n_aircraft: int, start_time: int, seed: int = 42):
        self.rng = random.Random(seed)
        self.t = start_time
        big = [a for a in airports if a.type == "large_airport"] or airports
        morocco = [a for a in airports if a.iso_country == "MA" and a.type in ("large_airport", "medium_airport")]
        self.hubs = big
        self.morocco = morocco or big
        self.fleet = [self._new_aircraft(i) for i in range(n_aircraft)]

    def _pick_route(self) -> tuple[Airport, Airport]:
        while True:
            pool_a = self.morocco if self.rng.random() < 0.45 else self.hubs
            pool_b = self.morocco if self.rng.random() < 0.25 else self.hubs
            a, b = self.rng.choice(pool_a), self.rng.choice(pool_b)
            if a.ident != b.ident and 150 < haversine_km(a.lat, a.lon, b.lat, b.lon) < 4500:
                return a, b

    def _new_aircraft(self, i: int) -> SimAircraft:
        prefix, country, _ = self.rng.choices(AIRLINES, weights=[w for *_, w in AIRLINES])[0]
        origin, dest = self._pick_route()
        ac = SimAircraft(icao24=f"{0x400000 + i * 7919:06x}", airline=prefix, country=country,
                         origin=origin, dest=dest)
        self._start_leg(ac, origin)
        # Spread the fleet: some start mid-flight.
        if self.rng.random() < 0.6:
            ac.phase = "airborne"
            total = haversine_km(ac.origin.lat, ac.origin.lon, ac.dest.lat, ac.dest.lon)
            ac.progress_km = self.rng.uniform(0.1, 0.9) * total
            ac.alt = ac.cruise_alt
        return ac

    def _start_leg(self, ac: SimAircraft, origin: Airport) -> None:
        ac.origin = origin
        _, ac.dest = self._pick_route_from(origin)
        ac.callsign = f"{ac.airline}{self.rng.randint(10, 9999)}"
        ac.phase, ac.phase_left = "parked", self.rng.uniform(*PARK_SECONDS)
        ac.progress_km, ac.alt = 0.0, 0.0
        ac.cruise_alt = self.rng.uniform(*CRUISE_ALT_M)
        ac.speed = self.rng.uniform(*CRUISE_SPEED_MS)
        ac.emergency = self.rng.random() < 0.002

    def _pick_route_from(self, origin: Airport) -> tuple[Airport, Airport]:
        for _ in range(50):
            pool = self.morocco if self.rng.random() < 0.35 else self.hubs
            b = self.rng.choice(pool)
            if b.ident != origin.ident and 150 < haversine_km(origin.lat, origin.lon, b.lat, b.lon) < 4500:
                return origin, b
        return self._pick_route()

    def step(self, dt: float) -> dict:
        """Advance the simulation by dt seconds and return an OpenSky-format payload."""
        self.t += int(dt)
        states = []
        for ac in self.fleet:
            total = haversine_km(ac.origin.lat, ac.origin.lon, ac.dest.lat, ac.dest.lon)
            if ac.phase == "parked":
                ac.phase_left -= dt
                if ac.phase_left <= 0:
                    ac.phase = "airborne"
                lat, lon, track, vrate, vel = ac.origin.lat, ac.origin.lon, 0.0, 0.0, 0.0
                on_ground = True
                if ac.phase == "airborne":   # just took off this step
                    ac.progress_km = ac.speed * 0.6 * dt / 1000 / 4
                    ac.alt = min(ac.cruise_alt, CLIMB_RATE * dt / 2)
                    on_ground = False
            else:
                ac.progress_km += ac.speed * dt / 1000
                remaining = total - ac.progress_km
                descent_km = ac.cruise_alt / 1000 * 18     # ~3 degree glide path * margin
                vrate = 0.0
                if remaining <= 0:
                    # Landed: report on ground at destination, then start next leg.
                    lat, lon = ac.dest.lat, ac.dest.lon
                    on_ground, vel, track, vrate = True, 8.0, 0.0, 0.0
                    ac.alt = 0.0
                    self._start_leg(ac, ac.dest)
                    states.append(self._row(ac, lat, lon, 0.0, True, vel, track, 0.0, ac.callsign))
                    continue
                if remaining < descent_km:
                    target = ac.cruise_alt * remaining / descent_km
                    vrate = -min(15.0, (ac.alt - target) / max(dt, 1))
                    ac.alt = max(300.0, target)
                elif ac.alt < ac.cruise_alt:
                    vrate = CLIMB_RATE
                    ac.alt = min(ac.cruise_alt, ac.alt + CLIMB_RATE * dt)
                f = min(1.0, ac.progress_km / total)
                lat, lon = interpolate(ac.origin.lat, ac.origin.lon, ac.dest.lat, ac.dest.lon, f)
                track = bearing_deg(lat, lon, ac.dest.lat, ac.dest.lon)
                vel, on_ground = ac.speed, False
            states.append(self._row(ac, lat, lon, ac.alt, on_ground, vel, track, vrate, ac.callsign))
        return {"time": self.t, "states": states}

    def _row(self, ac, lat, lon, alt, on_ground, vel, track, vrate, callsign) -> list:
        jitter = self.rng.randint(0, 5)
        if ac.emergency and not on_ground:
            squawk = "7700"
        else:   # ordinary transponder code (octal digits), never one of the 7500/7600/7700 emergencies
            squawk = f"{self.rng.randint(1, 6)}{self.rng.randint(0, 7)}{self.rng.randint(0, 7)}{self.rng.randint(0, 7)}"
        return [ac.icao24, f"{callsign:<8}", ac.country, self.t - jitter, self.t - jitter,
                round(lon, 5), round(lat, 5), None if on_ground else round(alt, 1), on_ground,
                round(vel, 2), round(track, 1), round(vrate, 2), None,
                None if on_ground else round(alt + 150, 1), squawk, False, 0]
