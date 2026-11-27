
  
    

    create or replace table "iceberg"."gold"."route_daily"
      
      WITH (partitioning = ARRAY['month(day)'],
  format = 'PARQUET')
    as (
      
-- Completed flights per route and day.
select
    cast(takeoff_at as date)                       as day,
    route,
    departure_airport,
    departure_city,
    departure_country,
    arrival_airport,
    arrival_city,
    arrival_country,
    case
        when departure_country = 'MA' and arrival_country = 'MA' then 'Morocco domestic'
        when departure_country = 'MA' or arrival_country = 'MA' then 'Morocco international'
        else 'Other'
    end                                            as morocco_segment,
    count(*)                                       as flights,
    count(distinct airline_icao)                   as airlines,
    round(avg(observed_duration_min), 1)           as avg_duration_min
from "iceberg"."silver"."flights"
where is_complete and route is not null
group by 1, 2, 3, 4, 5, 6, 7, 8, 9
    );

  