
select icao24, position_ts, count(*) as n
from "iceberg"."silver"."positions"
group by icao24, position_ts
having count(*) > 1
