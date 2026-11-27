
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  -- Integration check: every flight present in Bronze must exist in Silver (no CDC event lost
-- between the two layers). Returns the missing flight ids.
select distinct b.flight_id
from "iceberg"."bronze"."flights" b
left join "iceberg"."silver"."flights" s on s.flight_id = b.flight_id
where s.flight_id is null and b.__op <> 'd'
  
  
      
    ) dbt_internal_test