{{ config(materialized='table', alias='airports') }}
-- Current state of the airport reference table: last version per key (by WAL position),
-- dropping keys whose last event is a delete.
with ranked as (
    select *, row_number() over (partition by ident order by __lsn desc, __source_ts_ms desc) as rn
    from {{ source('bronze', 'airports') }}
)
select ident, type, name, latitude, longitude, elevation_ft, continent, iso_country, iso_region,
       municipality, iata_code, updated_at
from ranked
where rn = 1 and {{ is_live_version() }}
