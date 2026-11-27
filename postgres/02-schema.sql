-- SkyPulse transactional schema (OLTP side).
-- All timestamps are stored in UTC as TIMESTAMP (no time zone) so that Debezium
-- (time.precision.mode=connect) emits Kafka Connect Timestamp logical types, which the
-- Iceberg sink maps to Iceberg `timestamp` columns usable for time partitioning.

-- Reference data -------------------------------------------------------------
CREATE TABLE airports (
    ident         TEXT PRIMARY KEY,           -- ICAO-style identifier, e.g. GMMN (Casablanca)
    type          TEXT NOT NULL,              -- large_airport / medium_airport / ...
    name          TEXT NOT NULL,
    latitude      DOUBLE PRECISION NOT NULL,
    longitude     DOUBLE PRECISION NOT NULL,
    elevation_ft  INTEGER,
    continent     TEXT,
    iso_country   TEXT,
    iso_region    TEXT,
    municipality  TEXT,
    iata_code     TEXT,
    updated_at    TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);

CREATE TABLE airlines (
    icao_code   TEXT PRIMARY KEY,             -- e.g. RAM (Royal Air Maroc); = first 3 chars of callsign
    name        TEXT NOT NULL,
    iata_code   TEXT,
    callsign    TEXT,
    country     TEXT,
    active      BOOLEAN,
    updated_at  TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);

CREATE TABLE aircraft (
    icao24        TEXT PRIMARY KEY,           -- 24-bit ICAO transponder address (hex)
    registration  TEXT,
    manufacturer  TEXT,
    model         TEXT,
    typecode      TEXT,
    operator      TEXT,
    operator_icao TEXT,
    owner         TEXT,
    updated_at    TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);

-- Operational data -----------------------------------------------------------
-- Current state only: one row per aircraft currently visible. Every poll UPSERTs it,
-- aircraft that disappear are DELETEd. The full trajectory history only exists in the
-- CDC log (Kafka -> Iceberg Bronze): "the database is a cache of the log".
CREATE TABLE live_positions (
    icao24          TEXT PRIMARY KEY,
    callsign        TEXT,
    origin_country  TEXT,
    time_position   TIMESTAMP,                -- time of last position report
    last_contact    TIMESTAMP NOT NULL,       -- time of last message of any kind
    longitude       DOUBLE PRECISION,
    latitude        DOUBLE PRECISION,
    baro_altitude   DOUBLE PRECISION,         -- metres
    geo_altitude    DOUBLE PRECISION,         -- metres
    on_ground       BOOLEAN NOT NULL,
    velocity        DOUBLE PRECISION,         -- m/s over ground
    true_track      DOUBLE PRECISION,         -- degrees clockwise from north
    vertical_rate   DOUBLE PRECISION,         -- m/s
    squawk          TEXT,
    position_source SMALLINT,                 -- 0 ADS-B, 1 ASTERIX, 2 MLAT, 3 FLARM
    updated_at      TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);

-- Flight lifecycle derived by the poller:
--   AIRBORNE (takeoff detected or first seen in the air) -> LANDED | LOST (signal lost)
CREATE TABLE flights (
    flight_id          BIGSERIAL PRIMARY KEY,
    icao24             TEXT NOT NULL,
    callsign           TEXT,
    airline_icao       TEXT,
    status             TEXT NOT NULL CHECK (status IN ('AIRBORNE', 'LANDED', 'LOST')),
    departure_airport  TEXT,                  -- NULL when first seen already airborne
    arrival_airport    TEXT,
    first_seen         TIMESTAMP NOT NULL,
    takeoff_at         TIMESTAMP,
    landed_at          TIMESTAMP,
    last_seen          TIMESTAMP NOT NULL,
    max_baro_altitude  DOUBLE PRECISION,
    updated_at         TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);
-- At most one open flight per aircraft.
CREATE UNIQUE INDEX flights_one_open_per_aircraft ON flights (icao24) WHERE status = 'AIRBORNE';
CREATE INDEX flights_first_seen_idx ON flights (first_seen);

-- DELETE events must carry the whole old row (not just the primary key) so that the
-- append-only Bronze tables keep complete records (and NOT NULL columns stay valid).
ALTER TABLE live_positions REPLICA IDENTITY FULL;
ALTER TABLE flights REPLICA IDENTITY FULL;

-- CDC publication used by Debezium (pgoutput plugin).
CREATE PUBLICATION skypulse_pub FOR TABLE airports, airlines, aircraft, live_positions, flights;
