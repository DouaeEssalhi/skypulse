
  
    

    create or replace table "iceberg"."gold"."emergency_events"
      
      WITH (format = 'PARQUET')
    as (
      
-- Aircraft that squawked an emergency code (7500 hijack, 7600 radio failure, 7700 emergency).
select
    icao24,
    callsign,
    squawk,
    case squawk when '7500' then 'Unlawful interference'
                when '7600' then 'Radio failure'
                when '7700' then 'General emergency' end   as meaning,
    min(position_ts)                                       as first_seen,
    max(position_ts)                                       as last_seen,
    count(*)                                               as reports,
    min_by(latitude, position_ts)                          as first_latitude,
    min_by(longitude, position_ts)                         as first_longitude,
    max_by(region, position_ts)                            as last_region
from "iceberg"."silver"."positions"
where is_emergency
group by 1, 2, 3
    );

  