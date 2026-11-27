-- Singular test: a landing can never happen before the takeoff of the same flight.
select flight_id, takeoff_at, landed_at
from "iceberg"."silver"."flights"
where takeoff_at is not null and landed_at is not null and landed_at < takeoff_at