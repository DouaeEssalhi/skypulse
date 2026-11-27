
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with all_values as (

    select
        region as value_field,
        count(*) as n_records

    from "iceberg"."silver"."positions"
    group by region

)

select *
from all_values
where value_field not in (
    'Morocco','Europe','North Africa (other)','Atlantic / other'
)



  
  
      
    ) dbt_internal_test