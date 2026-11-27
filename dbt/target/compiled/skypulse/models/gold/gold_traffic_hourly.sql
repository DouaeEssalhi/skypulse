
-- Airspace load per hour and region. Incremental: recent hours are recomputed
-- (delete+insert) so late-arriving positions are included.
select
    date_trunc('hour', position_ts)                         as hour_ts,
    region,
    count(distinct icao24)                                  as aircraft,
    count(distinct case when not on_ground then icao24 end) as airborne_aircraft,
    count(*)                                                as position_reports,
    round(avg(case when not on_ground then altitude_ft end)) as avg_airborne_altitude_ft,
    round(avg(case when not on_ground then speed_kmh end), 1) as avg_airborne_speed_kmh,
    count(distinct airline_icao)                            as airlines
from "iceberg"."silver"."positions"

where position_ts >= (select coalesce(max(hour_ts), timestamp '1970-01-01 00:00:00 UTC') from "iceberg"."gold"."traffic_hourly")
                     - interval '2' hour

group by 1, 2