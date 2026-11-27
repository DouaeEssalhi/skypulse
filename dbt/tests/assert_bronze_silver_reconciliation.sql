-- Integration check: every flight present in Bronze must exist in Silver (no CDC event lost
-- between the two layers). Returns the missing flight ids.
select distinct b.flight_id
from {{ source('bronze', 'flights') }} b
left join {{ ref('silver_flights') }} s on s.flight_id = b.flight_id
where s.flight_id is null and b.__op <> 'd'
