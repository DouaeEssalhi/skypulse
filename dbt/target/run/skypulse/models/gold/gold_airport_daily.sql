
  
    

    create or replace table "iceberg"."gold"."airport_daily"
      
      WITH (partitioning = ARRAY['month(day)'],
  format = 'PARQUET')
    as (
      
-- Departures and arrivals per airport and day.
with movements as (
    select cast(takeoff_at as date) as day, departure_airport as airport, 'departure' as kind
    from "iceberg"."silver"."flights" where departure_airport is not null and takeoff_at is not null
    union all
    select cast(landed_at as date), arrival_airport, 'arrival'
    from "iceberg"."silver"."flights" where arrival_airport is not null and landed_at is not null
)
select
    m.day,
    m.airport,
    a.name                                        as airport_name,
    a.municipality                                as city,
    a.iso_country                                 as country,
    count_if(m.kind = 'departure')                as departures,
    count_if(m.kind = 'arrival')                  as arrivals,
    count(*)                                      as movements
from movements m
left join "iceberg"."silver"."airports" a on a.ident = m.airport
group by 1, 2, 3, 4, 5
    );

  