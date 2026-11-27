
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select icao_code
from "iceberg"."silver"."airlines"
where icao_code is null



  
  
      
    ) dbt_internal_test