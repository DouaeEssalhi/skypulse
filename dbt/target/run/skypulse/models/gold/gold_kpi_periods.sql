
  
    

    create or replace table "iceberg"."gold"."kpi_periods"
      
      WITH (format = 'PARQUET')
    as (
      
-- Headline KPIs over several look-back periods (relative to the latest observed data, so
-- the table is also meaningful when replaying historical recordings).
with ref_time as (
    select max(last_seen) as now_ts from "iceberg"."silver"."flights"
),
periods (period, hours, sort_order) as (
    values ('last 1 hour', 1, 1), ('last 6 hours', 6, 2), ('last 24 hours', 24, 3),
           ('last 7 days', 168, 4), ('last 30 days', 720, 5), ('all time', 1000000, 6)
)
select
    p.period,
    p.sort_order,
    count(f.flight_id)                                                   as flights,
    count(distinct f.icao24)                                             as aircraft,
    count(distinct f.airline_icao)                                       as airlines,
    count_if(f.status = 'LANDED')                                        as landed,
    count_if(f.status = 'LOST')                                          as lost_signal,
    round(100.0 * count_if(f.status = 'LOST') / nullif(count(f.flight_id), 0), 1) as lost_signal_pct,
    round(avg(case when f.is_complete then f.observed_duration_min end), 1)      as avg_duration_min,
    count_if(f.departure_country = 'MA' or f.arrival_country = 'MA')    as morocco_flights,
    max(r.now_ts)                                                        as reference_time
from periods p
cross join ref_time r
left join "iceberg"."silver"."flights" f
       on f.first_seen > r.now_ts - p.hours * interval '1' hour
group by 1, 2
    );

  