
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
select icao24, position_ts, count(*) as n
from "iceberg"."silver"."positions"
group by icao24, position_ts
having count(*) > 1

  
  
      
    ) dbt_internal_test