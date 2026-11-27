{{
  config(
    materialized='incremental',
    alias='positions',
    incremental_strategy='merge',
    unique_key=['icao24', 'position_ts'],
    properties={
      "format": "'PARQUET'",
      "partitioning": "ARRAY['day(position_ts)', 'bucket(icao24, 8)']",
      "sorted_by": "ARRAY['icao24', 'position_ts']"
    }
  )
}}
-- One clean row per (aircraft, report time): the trajectory history reconstructed from
-- the CDC log. Deduplicates replays/at-least-once redeliveries, drops delete markers and
-- invalid coordinates, adds derived attributes.
with src as (
    select *
    from {{ source('bronze', 'live_positions') }}
    where {{ is_live_version() }}
      and latitude between -90 and 90
      and longitude between -180 and 180
    {% if is_incremental() %}
      and last_contact > (select coalesce(max(position_ts), timestamp '1970-01-01 00:00:00 UTC')
                          from {{ this }}) - interval '{{ var("incremental_lookback_hours") }}' hour
    {% endif %}
),
dedup as (
    select *, row_number() over (partition by icao24, last_contact order by __lsn desc) as rn
    from src
)
select
    icao24,
    last_contact                                     as position_ts,
    upper(trim(callsign))                            as callsign,
    {{ airline_from_callsign('upper(trim(callsign))') }} as airline_icao,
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
    {{ region_of('latitude', 'longitude') }}          as region,
    cast(from_unixtime(__source_ts_ms / 1000.0) as timestamp(6) with time zone) as cdc_committed_at,
    __lsn                                            as cdc_lsn
from dedup
where rn = 1
