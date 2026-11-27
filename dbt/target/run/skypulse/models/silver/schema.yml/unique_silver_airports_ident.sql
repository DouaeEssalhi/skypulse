
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    ident as unique_field,
    count(*) as n_records

from "iceberg"."silver"."airports"
where ident is not null
group by ident
having count(*) > 1



  
  
      
    ) dbt_internal_test