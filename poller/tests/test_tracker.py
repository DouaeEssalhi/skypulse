from skypulse.geo import Airport, AirportIndex, haversine_km
from skypulse.opensky import parse_states
from skypulse.tracker import Tracker, airline_from_callsign

CMN = Airport("GMMN", "Casablanca Mohammed V", 33.3675, -7.58997, "MA", "large_airport")
CDG = Airport("LFPG", "Paris CDG", 49.0097, 2.5479, "FR", "large_airport")
INDEX = AirportIndex([CMN, CDG])


def state(icao, t, lat, lon, alt, ground, callsign="RAM750"):
    # OpenSky row layout
    return [icao, f"{callsign:<8}", "Morocco", t, t, lon, lat, alt, ground, 200.0, 30.0, 0.0,
            None, alt, "1234", False, 0]


def snap(t, *rows):
    return t, parse_states({"time": t, "states": list(rows)})


def test_parse_states_cleans_fields():
    [s] = parse_states({"time": 1, "states": [state("ABC123", 1, 33.0, -7.0, 1000.0, False)]})
    assert s.icao24 == "abc123" and s.callsign == "RAM750" and not s.on_ground


def test_parse_states_skips_malformed():
    assert parse_states({"time": 1, "states": [["x"], None]}) == []
    assert parse_states({"time": 1, "states": None}) == []


def test_airline_from_callsign():
    assert airline_from_callsign("RAM205") == "RAM"
    assert airline_from_callsign("CNABC") is None      # registration-style callsign
    assert airline_from_callsign(None) is None


def test_haversine_casablanca_paris():
    assert 1850 < haversine_km(CMN.lat, CMN.lon, CDG.lat, CDG.lon) < 1950


def test_takeoff_then_landing_lifecycle():
    tr = Tracker(INDEX, stale_after_seconds=900)
    cs = tr.apply(*snap(100, state("a1", 100, 33.37, -7.59, None, True)))
    assert len(cs.upserts) == 1 and not cs.new_flights            # parked: position only

    cs = tr.apply(*snap(200, state("a1", 200, 33.40, -7.50, 800.0, False)))
    [f] = cs.new_flights
    assert f.departure_airport == "GMMN" and f.takeoff_at is not None

    cs = tr.apply(*snap(300, state("a1", 300, 40.0, -3.0, 11000.0, False)))
    assert not cs.new_flights and not cs.closed_flights
    assert tr.open_flights["a1"].max_baro_altitude == 11000.0

    cs = tr.apply(*snap(400, state("a1", 400, 49.01, 2.55, None, True)))
    [c] = cs.closed_flights
    assert c.status == "LANDED" and c.arrival_airport == "LFPG" and "a1" not in tr.open_flights


def test_first_seen_airborne_has_unknown_departure():
    tr = Tracker(INDEX)
    cs = tr.apply(*snap(100, state("b2", 100, 40.0, -3.0, 10000.0, False)))
    [f] = cs.new_flights
    assert f.departure_airport is None and f.takeoff_at is None


def test_unchanged_last_contact_produces_no_write():
    tr = Tracker(INDEX)
    tr.apply(*snap(100, state("c3", 100, 40.0, -3.0, 10000.0, False)))
    cs = tr.apply(*snap(110, state("c3", 100, 40.0, -3.0, 10000.0, False)))
    assert cs.upserts == [] and cs.new_flights == []


def test_stale_aircraft_deleted_and_flight_lost_at_altitude():
    tr = Tracker(INDEX, stale_after_seconds=900)
    tr.apply(*snap(100, state("d4", 100, 40.0, -3.0, 10000.0, False)))
    cs = tr.apply(*snap(500, ))                                   # not stale yet
    assert cs.deletes == []
    cs = tr.apply(*snap(1100, ))
    assert cs.deletes == ["d4"]
    [c] = cs.closed_flights
    assert c.status == "LOST" and c.arrival_airport is None


def test_stale_aircraft_low_near_airport_counts_as_landed():
    tr = Tracker(INDEX, stale_after_seconds=900)
    tr.apply(*snap(100, state("e5", 100, 33.38, -7.60, 400.0, False)))
    [c] = tr.apply(*snap(1100, )).closed_flights
    assert c.status == "LANDED" and c.arrival_airport == "GMMN"


def test_out_of_order_report_is_ignored():
    tr = Tracker(INDEX)
    tr.apply(*snap(200, state("f6", 200, 40.0, -3.0, 10000.0, False)))
    cs = tr.apply(*snap(210, state("f6", 150, 49.01, 2.55, None, True)))   # older report
    assert cs.upserts == [] and cs.closed_flights == []
    assert "f6" in tr.open_flights
