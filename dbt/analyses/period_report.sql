-- Parameterised period analysis. Compile with:
--   dbt compile --select period_report --vars '{start_ts: "2026-12-01 00:00:00", end_ts: "2026-12-02 00:00:00"}'
-- and run the SQL from target/compiled/... in Trino.
select
    airline_icao,
    max(airline_name)                                   as airline,
    count(*)                                            as flights,
    count_if(departure_country = 'MA' or arrival_country = 'MA') as morocco_flights,
    round(avg(observed_duration_min), 1)                as avg_duration_min
from {{ ref('silver_flights') }}
where first_seen >= timestamp '{{ var("start_ts") }} UTC'
  and first_seen <  timestamp '{{ var("end_ts") }} UTC'
group by 1
order by flights desc
limit 20
