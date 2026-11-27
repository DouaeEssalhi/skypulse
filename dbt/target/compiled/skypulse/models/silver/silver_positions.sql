
-- One clean row per (aircraft, report time): the trajectory history reconstructed from
-- the CDC log. Deduplicates replays/at-least-once redeliveries, drops delete markers and
-- invalid coordinates, adds derived attributes.
with src as (
    select *
    from "iceberg"."bronze"."live_positions"
    where (__op in ('c', 'u', 'r') and coalesce(__deleted, 'false') = 'false')
      and latitude between -90 and 90
      and longitude between -180 and 180
    
      and last_contact > (select coalesce(max(position_ts), timestamp '1970-01-01 00:00:00 UTC')
                          from "iceberg"."silver"."positions") - interval '2' hour
    
),
dedup as (
    select *, row_number() over (partition by icao24, last_contact order by __lsn desc) as rn
    from src
)
select
    icao24,
    last_contact                                     as position_ts,
    upper(trim(callsign))                            as callsign,
    nullif(regexp_extract(upper(trim(callsign)), '^([A-Z]{3})[0-9]', 1), '') as airline_icao,
    origin_country,
    latitude,
    longitude,
    baro_altitude                                    as altitude_m,
    round(baro_altitude * 3.28084)                   as altitude_ft,
    round(velocity * 3.6, 1)                         as speed_kmh,
    true_track                                       as heading_deg,
    vertical_rate                                    as vertical_rate_ms,
    on_ground,
    squawk,
    squawk in ('7500', '7600', '7700')               as is_emergency,
    case
        when latitude between 27.6 and 35.95 and longitude between -13.2 and -1.0 then 'Morocco'
        when latitude >= 36 and longitude between -25 and 45 then 'Europe'
        when latitude < 36 and longitude between -1.0 and 40 then 'North Africa (other)'
        else 'Atlantic / other'
    end          as region,
    cast(from_unixtime(__source_ts_ms / 1000.0) as timestamp(6) with time zone) as cdc_committed_at,
    __lsn                                            as cdc_lsn
from dedup
where rn = 1