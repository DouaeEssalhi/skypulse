from skypulse.geo import Airport, AirportIndex
from skypulse.opensky import parse_states
from skypulse.simulator import Simulator
from skypulse.tracker import Tracker

AIRPORTS = [
    Airport("GMMN", "Casablanca", 33.3675, -7.58997, "MA", "large_airport"),
    Airport("GMMX", "Marrakech", 31.6069, -8.0363, "MA", "large_airport"),
    Airport("LFPG", "Paris CDG", 49.0097, 2.5479, "FR", "large_airport"),
    Airport("LEMD", "Madrid", 40.4719, -3.5626, "ES", "large_airport"),
    Airport("EDDF", "Frankfurt", 50.0333, 8.5706, "DE", "large_airport"),
]


def test_simulator_emits_valid_opensky_payloads():
    sim = Simulator(AIRPORTS, n_aircraft=20, start_time=1_700_000_000)
    p = sim.step(60)
    assert p["time"] == 1_700_000_060 and len(p["states"]) == 20
    states = parse_states(p)
    assert len(states) == 20 and all(s.has_position for s in states)
    assert all(-90 <= s.latitude <= 90 for s in states)


def test_simulated_day_produces_full_flight_lifecycle():
    sim = Simulator(AIRPORTS, n_aircraft=30, start_time=1_700_000_000, seed=7)
    tr = Tracker(AirportIndex(AIRPORTS))
    takeoffs = landings = 0
    for _ in range(24 * 60):                     # one simulated day at 60 s resolution
        p = sim.step(60)
        cs = tr.apply(p["time"], parse_states(p))
        takeoffs += sum(1 for f in cs.new_flights if f.departure_airport)
        landings += sum(1 for c in cs.closed_flights if c.status == "LANDED" and c.arrival_airport)
    assert takeoffs > 20 and landings > 20
