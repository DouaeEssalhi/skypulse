
  
    

    create or replace table "iceberg"."silver"."airlines"
      
      WITH (format = 'PARQUET')
    as (
      
with ranked as (
    select *, row_number() over (partition by icao_code order by __lsn desc, __source_ts_ms desc) as rn
    from "iceberg"."bronze"."airlines"
)
select icao_code, name, iata_code, callsign, country, active, updated_at
from ranked
where rn = 1 and (__op in ('c', 'u', 'r') and coalesce(__deleted, 'false') = 'false')
    );

  