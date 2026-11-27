
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select position_ts
from "iceberg"."silver"."positions"
where position_ts is null



  
  
      
    ) dbt_internal_test