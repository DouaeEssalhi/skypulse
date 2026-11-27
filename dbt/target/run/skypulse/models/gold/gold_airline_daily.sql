
  
    

    create or replace table "iceberg"."gold"."airline_daily"
      
      WITH (format = 'PARQUET',
  partitioning = ARRAY['month(day)'])
    as (
      
-- Activity per airline and day (by first time the flight was observed).
select
    cast(first_seen as date)                                  as day,
    airline_icao,
    max(airline_name)                                         as airline_name,
    max(airline_country)                                      as airline_country,
    count(*)                                                  as flights,
    count_if(status = 'LANDED')                               as landed,
    count_if(status = 'LOST')                                 as lost_signal,
    count_if(status = 'AIRBORNE')                             as still_airborne,
    count(distinct icao24)                                    as aircraft_used,
    round(avg(case when is_complete then observed_duration_min end), 1) as avg_duration_min,
    round(avg(max_altitude_ft))                               as avg_max_altitude_ft
from "iceberg"."silver"."flights"
where airline_icao is not null
group by 1, 2
    );

  