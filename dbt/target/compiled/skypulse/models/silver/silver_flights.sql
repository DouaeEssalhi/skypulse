
-- Current state of each flight (latest CDC version wins), enriched with airline and
-- airport reference data. Incremental: only flights that changed since the last run
-- are recomputed and MERGEd (upsert) into the Iceberg table.
with changed as (
    select *
    from "iceberg"."bronze"."flights"
    
    where __source_ts_ms > (select coalesce(max(cdc_source_ts_ms), 0) from "iceberg"."silver"."flights")
                           - 2 * 3600 * 1000
    
),
latest as (
    select *, row_number() over (partition by flight_id order by __lsn desc, __source_ts_ms desc) as rn
    from changed
)
select
    f.flight_id,
    f.icao24,
    upper(trim(f.callsign))                                    as callsign,
    coalesce(f.airline_icao, nullif(regexp_extract(upper(trim(f.callsign)), '^([A-Z]{3})[0-9]', 1), '')) as airline_icao,
    al.name                                                    as airline_name,
    al.country                                                 as airline_country,
    f.status,
    f.departure_airport,
    dep.name                                                   as departure_airport_name,
    dep.municipality                                           as departure_city,
    dep.iso_country                                            as departure_country,
    f.arrival_airport,
    arr.name                                                   as arrival_airport_name,
    arr.municipality                                           as arrival_city,
    arr.iso_country                                            as arrival_country,
    case when f.departure_airport is not null and f.arrival_airport is not null
         then f.departure_airport || '-' || f.arrival_airport end as route,
    f.first_seen,
    f.takeoff_at,
    f.landed_at,
    f.last_seen,
    date_diff('minute', coalesce(f.takeoff_at, f.first_seen), coalesce(f.landed_at, f.last_seen))
                                                               as observed_duration_min,
    f.takeoff_at is not null and f.landed_at is not null       as is_complete,
    round(f.max_baro_altitude * 3.28084)                       as max_altitude_ft,
    f.__source_ts_ms                                           as cdc_source_ts_ms
from latest f
left join "iceberg"."silver"."airlines" al on al.icao_code = coalesce(f.airline_icao, nullif(regexp_extract(upper(trim(f.callsign)), '^([A-Z]{3})[0-9]', 1), ''))
left join "iceberg"."silver"."airports" dep on dep.ident = f.departure_airport
left join "iceberg"."silver"."airports" arr on arr.ident = f.arrival_airport
where f.rn = 1 and (__op in ('c', 'u', 'r') and coalesce(__deleted, 'false') = 'false')