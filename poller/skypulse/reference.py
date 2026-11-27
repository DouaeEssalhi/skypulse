"""Reference data: airports (OurAirports), airlines (OpenFlights), aircraft (OpenSky, optional).

Files are downloaded once and cached under DATA_DIR/reference so restarts and offline
runs work. Loading uses UPSERT ... WHERE row changed, so re-runs only produce CDC
events for rows that actually changed.
"""
from __future__ import annotations

import csv
import io
import logging
import os

import requests

from .geo import Airport

log = logging.getLogger(__name__)

AIRPORTS_URL = "https://raw.githubusercontent.com/davidmegginson/ourairports-data/main/airports.csv"
AIRLINES_URL = "https://raw.githubusercontent.com/jpatokal/openflights/master/data/airlines.dat"
AIRCRAFT_URL = "https://opensky-network.org/datasets/metadata/aircraftDatabase.csv"
AIRPORT_TYPES = {"large_airport", "medium_airport"}


def _cached(url: str, path: str) -> str:
    if not os.path.exists(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        log.info("downloading %s", url)
        r = requests.get(url, timeout=120)
        r.raise_for_status()
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(r.content)
        os.replace(tmp, path)
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read()


def _num(v: str, cast=float):
    try:
        return cast(v) if v not in ("", None) else None
    except ValueError:
        return None


def parse_airports(text: str) -> list[dict]:
    rows = []
    for r in csv.DictReader(io.StringIO(text)):
        if r.get("type") not in AIRPORT_TYPES:
            continue
        lat, lon = _num(r.get("latitude_deg")), _num(r.get("longitude_deg"))
        if lat is None or lon is None:
            continue
        rows.append({
            "ident": r["ident"], "type": r["type"], "name": r["name"], "latitude": lat, "longitude": lon,
            "elevation_ft": _num(r.get("elevation_ft"), int), "continent": r.get("continent") or None,
            "iso_country": r.get("iso_country") or None, "iso_region": r.get("iso_region") or None,
            "municipality": r.get("municipality") or None, "iata_code": r.get("iata_code") or None,
        })
    return rows


def parse_airlines(text: str) -> list[dict]:
    """OpenFlights airlines.dat: id,name,alias,iata,icao,callsign,country,active (\\N = null)."""
    best: dict[str, dict] = {}
    for r in csv.reader(io.StringIO(text)):
        if len(r) < 8:
            continue
        clean = [None if v in ("\\N", "", "-", "N/A") else v for v in r]
        icao = clean[4]
        if not icao or len(icao) != 3 or not icao.isalpha():
            continue
        row = {"icao_code": icao.upper(), "name": clean[1] or icao, "iata_code": clean[3],
               "callsign": clean[5], "country": clean[6], "active": clean[7] == "Y"}
        if icao.upper() not in best or (row["active"] and not best[icao.upper()]["active"]):
            best[icao.upper()] = row
    return list(best.values())


def to_airports(rows: list[dict]) -> list[Airport]:
    return [Airport(r["ident"], r["name"], r["latitude"], r["longitude"], r["iso_country"] or "", r["type"])
            for r in rows]


def _upsert(conn, table: str, key: str, rows: list[dict]) -> int:
    if not rows:
        return 0
    cols = list(rows[0].keys())
    non_key = [c for c in cols if c != key]
    sql = (
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('%(' + c + ')s' for c in cols)}) "
        f"ON CONFLICT ({key}) DO UPDATE SET "
        + ", ".join(f"{c} = EXCLUDED.{c}" for c in non_key)
        + ", updated_at = (now() AT TIME ZONE 'utc') "
        f"WHERE ({', '.join(table + '.' + c for c in non_key)}) "
        f"IS DISTINCT FROM ({', '.join('EXCLUDED.' + c for c in non_key)})"
    )
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
    conn.commit()
    return len(rows)


def load_reference(conn, data_dir: str, load_aircraft_db: bool = False) -> list[Airport]:
    ref = os.path.join(data_dir, "reference")
    airports = parse_airports(_cached(AIRPORTS_URL, os.path.join(ref, "airports.csv")))
    log.info("airports: %d rows upserted", _upsert(conn, "airports", "ident", airports))
    airlines = parse_airlines(_cached(AIRLINES_URL, os.path.join(ref, "airlines.dat")))
    log.info("airlines: %d rows upserted", _upsert(conn, "airlines", "icao_code", airlines))
    if load_aircraft_db:
        try:
            text = _cached(AIRCRAFT_URL, os.path.join(ref, "aircraftDatabase.csv"))
            rows = [{"icao24": r["icao24"].lower(), "registration": r.get("registration") or None,
                     "manufacturer": r.get("manufacturername") or None, "model": r.get("model") or None,
                     "typecode": r.get("typecode") or None, "operator": r.get("operator") or None,
                     "operator_icao": r.get("operatoricao") or None, "owner": r.get("owner") or None}
                    for r in csv.DictReader(io.StringIO(text)) if r.get("icao24")]
            log.info("aircraft: %d rows upserted", _upsert(conn, "aircraft", "icao24", rows))
        except Exception as exc:  # optional dataset; never block the pipeline on it
            log.warning("aircraft database not loaded: %s", exc)
    return to_airports(airports)
