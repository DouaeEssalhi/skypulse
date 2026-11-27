
    -- Build actual result given inputs
with dbt_internal_unit_test_actual as (
  select
    "flight_id","status","callsign","airline_name","route","departure_country","arrival_city","observed_duration_min","is_complete","max_altitude_ft", 'actual' as "actual_or_expected"
  from (
    
-- Current state of each flight (latest CDC version wins), enriched with airline and
-- airport reference data. Incremental: only flights that changed since the last run
-- are recomputed and MERGEd (upsert) into the Iceberg table.
with  __dbt__cte__bronze__flights as (

-- Fixture for flights
select try_cast(1 as bigint) as "flight_id", try_cast('abc123' as varchar) as "icao24", try_cast('RAM205  ' as varchar) as "callsign", try_cast('RAM' as varchar) as "airline_icao", try_cast('LANDED' as varchar) as "status", try_cast('GMMN' as varchar) as "departure_airport", try_cast('LFPG' as varchar) as "arrival_airport", try_cast('2026-11-27 10:00:00' as timestamp(6) with time zone) as "first_seen", try_cast('2026-11-27 10:00:00' as timestamp(6) with time zone) as "takeoff_at", try_cast('2026-11-27 12:45:00' as timestamp(6) with time zone) as "landed_at", try_cast('2026-11-27 12:45:00' as timestamp(6) with time zone) as "last_seen", try_cast(11000.0 as double) as "max_baro_altitude", try_cast(null as timestamp(6) with time zone) as "updated_at", try_cast('false' as varchar) as "__deleted", try_cast('u' as varchar) as "__op", try_cast(null as varchar) as "__table", try_cast(200 as bigint) as "__lsn", try_cast(2 as bigint) as "__source_ts_ms"
union all
select try_cast(1 as bigint) as "flight_id", try_cast('abc123' as varchar) as "icao24", try_cast('RAM205  ' as varchar) as "callsign", try_cast('RAM' as varchar) as "airline_icao", try_cast('AIRBORNE' as varchar) as "status", try_cast('GMMN' as varchar) as "departure_airport", try_cast(null as varchar) as "arrival_airport", try_cast('2026-11-27 10:00:00' as timestamp(6) with time zone) as "first_seen", try_cast('2026-11-27 10:00:00' as timestamp(6) with time zone) as "takeoff_at", try_cast(null as timestamp(6) with time zone) as "landed_at", try_cast('2026-11-27 10:00:00' as timestamp(6) with time zone) as "last_seen", try_cast(null as double) as "max_baro_altitude", try_cast(null as timestamp(6) with time zone) as "updated_at", try_cast('false' as varchar) as "__deleted", try_cast('c' as varchar) as "__op", try_cast(null as varchar) as "__table", try_cast(100 as bigint) as "__lsn", try_cast(1 as bigint) as "__source_ts_ms"
),  __dbt__cte__airlines as (

-- Fixture for silver_airlines
select try_cast('RAM' as varchar) as "icao_code", try_cast('Royal Air Maroc' as varchar) as "name", try_cast(null as varchar) as "iata_code", try_cast(null as varchar) as "callsign", try_cast('Morocco' as varchar) as "country", try_cast(null as boolean) as "active", try_cast(null as timestamp(6) with time zone) as "updated_at"
),  __dbt__cte__airports as (

-- Fixture for silver_airports
select try_cast('GMMN' as varchar) as "ident", try_cast(null as varchar) as "type", try_cast('Mohammed V International' as varchar) as "name", try_cast(null as double) as "latitude", try_cast(null as double) as "longitude", try_cast(null as integer) as "elevation_ft", try_cast(null as varchar) as "continent", try_cast('MA' as varchar) as "iso_country", try_cast(null as varchar) as "iso_region", try_cast('Casablanca' as varchar) as "municipality", try_cast(null as varchar) as "iata_code", try_cast(null as timestamp(6) with time zone) as "updated_at"
union all
select try_cast('LFPG' as varchar) as "ident", try_cast(null as varchar) as "type", try_cast('Charles de Gaulle' as varchar) as "name", try_cast(null as double) as "latitude", try_cast(null as double) as "longitude", try_cast(null as integer) as "elevation_ft", try_cast(null as varchar) as "continent", try_cast('FR' as varchar) as "iso_country", try_cast(null as varchar) as "iso_region", try_cast('Paris' as varchar) as "municipality", try_cast(null as varchar) as "iata_code", try_cast(null as timestamp(6) with time zone) as "updated_at"
), changed as (
    select *
    from __dbt__cte__bronze__flights
    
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
left join __dbt__cte__airlines al on al.icao_code = coalesce(f.airline_icao, nullif(regexp_extract(upper(trim(f.callsign)), '^([A-Z]{3})[0-9]', 1), ''))
left join __dbt__cte__airports dep on dep.ident = f.departure_airport
left join __dbt__cte__airports arr on arr.ident = f.arrival_airport
where f.rn = 1 and (__op in ('c', 'u', 'r') and coalesce(__deleted, 'false') = 'false')
  ) _dbt_internal_unit_test_actual
),
-- Build expected result
dbt_internal_unit_test_expected as (
  select
    "flight_id", "status", "callsign", "airline_name", "route", "departure_country", "arrival_city", "observed_duration_min", "is_complete", "max_altitude_ft", 'expected' as "actual_or_expected"
  from (
    select try_cast(1 as bigint) as "flight_id", try_cast('LANDED' as varchar) as "status", try_cast('RAM205' as varchar) as "callsign", try_cast('Royal Air Maroc' as varchar) as "airline_name", try_cast('GMMN-LFPG' as varchar) as "route", try_cast('MA' as varchar) as "departure_country", try_cast('Paris' as varchar) as "arrival_city", try_cast(165 as bigint) as "observed_duration_min", try_cast(True as boolean) as "is_complete", try_cast(36089 as double) as "max_altitude_ft"
  ) _dbt_internal_unit_test_expected
)
-- Union actual and expected results
select * from dbt_internal_unit_test_actual
union all
select * from dbt_internal_unit_test_expected