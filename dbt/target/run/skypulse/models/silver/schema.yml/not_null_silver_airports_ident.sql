
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select ident
from "iceberg"."silver"."airports"
where ident is null



  
  
      
    ) dbt_internal_test