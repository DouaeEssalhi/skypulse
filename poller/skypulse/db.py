"""Applies a ChangeSet to PostgreSQL in a single transaction (atomic per snapshot)."""
from __future__ import annotations

import psycopg

from .opensky import StateVector
from .tracker import ChangeSet, OpenFlight, airline_from_callsign, ts

UPSERT_POSITION = """
INSERT INTO live_positions (icao24, callsign, origin_country, time_position, last_contact, longitude,
    latitude, baro_altitude, geo_altitude, on_ground, velocity, true_track, vertical_rate, squawk,
    position_source, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, (now() AT TIME ZONE 'utc'))
ON CONFLICT (icao24) DO UPDATE SET
    callsign = EXCLUDED.callsign, origin_country = EXCLUDED.origin_country,
    time_position = EXCLUDED.time_position, last_contact = EXCLUDED.last_contact,
    longitude = EXCLUDED.longitude, latitude = EXCLUDED.latitude,
    baro_altitude = EXCLUDED.baro_altitude, geo_altitude = EXCLUDED.geo_altitude,
    on_ground = EXCLUDED.on_ground, velocity = EXCLUDED.velocity, true_track = EXCLUDED.true_track,
    vertical_rate = EXCLUDED.vertical_rate, squawk = EXCLUDED.squawk,
    position_source = EXCLUDED.position_source, updated_at = EXCLUDED.updated_at
"""

INSERT_FLIGHT = """
INSERT INTO flights (icao24, callsign, airline_icao, status, departure_airport, first_seen,
    takeoff_at, last_seen, max_baro_altitude)
VALUES (%s, %s, %s, 'AIRBORNE', %s, %s, %s, %s, %s)
RETURNING flight_id
"""

CLOSE_FLIGHT = """
UPDATE flights SET status = %s, arrival_airport = %s, landed_at = %s, last_seen = %s,
    max_baro_altitude = %s, callsign = COALESCE(callsign, %s), airline_icao = COALESCE(airline_icao, %s),
    updated_at = (now() AT TIME ZONE 'utc')
WHERE flight_id = %s
"""


def _pos_row(s: StateVector) -> tuple:
    return (s.icao24, s.callsign, s.origin_country, ts(s.time_position), ts(s.last_contact), s.longitude,
            s.latitude, s.baro_altitude, s.geo_altitude, s.on_ground, s.velocity, s.true_track,
            s.vertical_rate, s.squawk, s.position_source)


def apply_changes(conn: psycopg.Connection, cs: ChangeSet) -> None:
    with conn.transaction(), conn.cursor() as cur:
        if cs.upserts:
            cur.executemany(UPSERT_POSITION, [_pos_row(s) for s in cs.upserts])
        if cs.deletes:
            cur.execute("DELETE FROM live_positions WHERE icao24 = ANY(%s)", (cs.deletes,))
        # Close before open: an aircraft can land and (in a later snapshot) take off again,
        # and the partial unique index allows only one AIRBORNE flight per aircraft.
        for c in cs.closed_flights:
            f = c.flight
            if f.flight_id is None:      # opened and closed within the same snapshot
                cur.execute(INSERT_FLIGHT, (f.icao24, f.callsign, airline_from_callsign(f.callsign),
                                            f.departure_airport, f.first_seen, f.takeoff_at,
                                            f.last_seen or f.first_seen, f.max_baro_altitude))
                f.flight_id = cur.fetchone()[0]
            cur.execute(CLOSE_FLIGHT, (c.status, c.arrival_airport, c.landed_at, c.last_seen,
                                       f.max_baro_altitude, f.callsign, airline_from_callsign(f.callsign),
                                       f.flight_id))
        for f in cs.new_flights:
            if f.flight_id is not None:
                continue
            cur.execute(INSERT_FLIGHT, (f.icao24, f.callsign, airline_from_callsign(f.callsign),
                                        f.departure_airport, f.first_seen, f.takeoff_at,
                                        f.last_seen or f.first_seen, f.max_baro_altitude))
            f.flight_id = cur.fetchone()[0]


def load_state(conn: psycopg.Connection) -> tuple[list[StateVector], list[OpenFlight]]:
    """Read current positions and open flights so the tracker survives restarts."""
    with conn.cursor() as cur:
        cur.execute("""SELECT icao24, callsign, origin_country,
                              extract(epoch FROM time_position)::bigint, extract(epoch FROM last_contact)::bigint,
                              longitude, latitude, baro_altitude, on_ground, velocity, true_track,
                              vertical_rate, geo_altitude, squawk, position_source
                       FROM live_positions""")
        states = [StateVector(*r) for r in cur.fetchall()]
        cur.execute("""SELECT flight_id, icao24, callsign, departure_airport, first_seen, takeoff_at,
                              max_baro_altitude, last_seen
                       FROM flights WHERE status = 'AIRBORNE'""")
        flights = [OpenFlight(*r) for r in cur.fetchall()]
    conn.commit()
    return states, flights
