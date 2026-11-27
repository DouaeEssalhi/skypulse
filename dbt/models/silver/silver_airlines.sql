{{ config(materialized='table', alias='airlines') }}
with ranked as (
    select *, row_number() over (partition by icao_code order by __lsn desc, __source_ts_ms desc) as rn
    from {{ source('bronze', 'airlines') }}
)
select icao_code, name, iata_code, callsign, country, active, updated_at
from ranked
where rn = 1 and {{ is_live_version() }}
