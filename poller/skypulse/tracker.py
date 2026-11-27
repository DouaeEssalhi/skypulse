"""Pure change-detection logic: turns successive snapshots into OLTP writes.

Kept free of I/O so it can be unit-tested. `Tracker.apply(snapshot)` returns a
`ChangeSet` describing exactly which INSERT/UPDATE/DELETE statements the database
layer must run. Those writes are what Debezium later captures as CDC events.

Flight lifecycle rules
  * aircraft airborne and no open flight      -> new flight AIRBORNE
      - if it was on the ground in the previous snapshot: takeoff, departure = nearest airport
      - otherwise it was first seen in the air: departure unknown
  * aircraft on ground with an open flight    -> flight LANDED, arrival = nearest airport
  * aircraft not reported for `stale_after` s -> live position DELETED; an open flight is
      closed as LANDED if it was low and near an airport, else LOST (left coverage)
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone

from .geo import AirportIndex
from .opensky import StateVector

LOW_ALTITUDE_M = 1200       # below this, a vanished aircraft near an airport is assumed landed
LANDED_RADIUS_KM = 25


def ts(epoch: int | None) -> datetime | None:
    """Epoch seconds -> naive UTC datetime (DB stores UTC TIMESTAMP)."""
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc).replace(tzinfo=None)


def airline_from_callsign(callsign: str | None) -> str | None:
    """ICAO airline designator = first 3 letters of an airline callsign (e.g. RAM205 -> RAM)."""
    if callsign and len(callsign) >= 4 and callsign[:3].isalpha() and callsign[3].isdigit():
        return callsign[:3].upper()
    return None


@dataclass
class OpenFlight:
    flight_id: int | None          # None until inserted (DB assigns BIGSERIAL)
    icao24: str
    callsign: str | None
    departure_airport: str | None
    first_seen: datetime
    takeoff_at: datetime | None
    max_baro_altitude: float | None = None
    last_seen: datetime | None = None


@dataclass
class FlightClose:
    flight: OpenFlight
    status: str                    # LANDED | LOST
    arrival_airport: str | None
    landed_at: datetime | None
    last_seen: datetime


@dataclass
class ChangeSet:
    upserts: list[StateVector] = field(default_factory=list)
    deletes: list[str] = field(default_factory=list)
    new_flights: list[OpenFlight] = field(default_factory=list)
    closed_flights: list[FlightClose] = field(default_factory=list)

    def summary(self) -> str:
        return (f"upserts={len(self.upserts)} deletes={len(self.deletes)} "
                f"takeoffs/new={len(self.new_flights)} closed={len(self.closed_flights)}")


class Tracker:
    def __init__(self, airports: AirportIndex, stale_after_seconds: int = 900):
        self.airports = airports
        self.stale_after = stale_after_seconds
        self.known: dict[str, StateVector] = {}
        self.open_flights: dict[str, OpenFlight] = {}

    def _nearest_ident(self, s: StateVector | None) -> str | None:
        if s is None or not s.has_position:
            return None
        a = self.airports.nearest(s.latitude, s.longitude, LANDED_RADIUS_KM)
        return a.ident if a else None

    def apply(self, snapshot_time: int, states: list[StateVector]) -> ChangeSet:
        cs = ChangeSet()
        seen: set[str] = set()
        for s in states:
            if not s.has_position:
                continue
            seen.add(s.icao24)
            prev = self.known.get(s.icao24)
            if prev is not None and s.last_contact <= prev.last_contact:
                # nothing new (same report) or an out-of-order/stale report: ignoring it keeps
                # event time monotonic per aircraft (no landing before takeoff) -> no write
                continue
            cs.upserts.append(s)
            self.known[s.icao24] = s
            flight = self.open_flights.get(s.icao24)

            if not s.on_ground:
                if flight is None:
                    took_off = prev is not None and prev.on_ground
                    flight = OpenFlight(
                        flight_id=None,
                        icao24=s.icao24,
                        callsign=s.callsign,
                        departure_airport=self._nearest_ident(prev) if took_off else None,
                        first_seen=ts(s.last_contact),
                        takeoff_at=ts(s.last_contact) if took_off else None,
                    )
                    self.open_flights[s.icao24] = flight
                    cs.new_flights.append(flight)
                if s.baro_altitude is not None:
                    flight.max_baro_altitude = max(flight.max_baro_altitude or 0.0, s.baro_altitude)
                if flight.callsign is None and s.callsign:
                    flight.callsign = s.callsign
                flight.last_seen = ts(s.last_contact)
            elif flight is not None:
                cs.closed_flights.append(FlightClose(
                    flight=flight, status="LANDED", arrival_airport=self._nearest_ident(s),
                    landed_at=ts(s.last_contact), last_seen=ts(s.last_contact)))
                del self.open_flights[s.icao24]

        # Aircraft that stopped reporting.
        for icao24, prev in list(self.known.items()):
            if icao24 in seen or snapshot_time - prev.last_contact < self.stale_after:
                continue
            cs.deletes.append(icao24)
            del self.known[icao24]
            flight = self.open_flights.pop(icao24, None)
            if flight is not None:
                low = prev.baro_altitude is not None and prev.baro_altitude < LOW_ALTITUDE_M
                arrival = self._nearest_ident(prev) if low else None
                cs.closed_flights.append(FlightClose(
                    flight=flight,
                    status="LANDED" if arrival else "LOST",
                    arrival_airport=arrival,
                    landed_at=ts(prev.last_contact) if arrival else None,
                    last_seen=ts(prev.last_contact)))
        return cs

    def restore(self, states: list[StateVector], flights: list[OpenFlight]) -> None:
        """Rebuild in-memory state from the database after a restart."""
        self.known = {s.icao24: s for s in states}
        self.open_flights = {f.icao24: replace(f) for f in flights}
