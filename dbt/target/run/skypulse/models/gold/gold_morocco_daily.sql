
  
    

    create or replace table "iceberg"."gold"."morocco_daily"
      
      WITH (format = 'PARQUET')
    as (
      
-- Daily summary of Moroccan air traffic (featured country).
with f as (
    select * from "iceberg"."silver"."flights"
    where departure_country = 'MA' or arrival_country = 'MA'
)
select
    cast(coalesce(takeoff_at, landed_at, first_seen) as date)          as day,
    count_if(departure_country = 'MA')                                 as departures_from_morocco,
    count_if(arrival_country = 'MA')                                   as arrivals_to_morocco,
    count_if(departure_country = 'MA' and arrival_country = 'MA')      as domestic_flights,
    -- international = both ends known and one of them outside Morocco
    count_if(departure_country = 'MA' and arrival_country is not null and arrival_country <> 'MA')
                                                                       as outbound_international,
    count_if(arrival_country = 'MA' and departure_country is not null and departure_country <> 'MA')
                                                                       as inbound_international,
    count_if(departure_country = 'MA' and arrival_country is null)     as departures_in_progress,
    count(distinct airline_icao)                                       as airlines,
    count_if(airline_icao in ('RAM', 'MAC'))                           as moroccan_carrier_flights,
    round(avg(case when is_complete then observed_duration_min end), 1) as avg_duration_min
from f
group by 1
    );

  