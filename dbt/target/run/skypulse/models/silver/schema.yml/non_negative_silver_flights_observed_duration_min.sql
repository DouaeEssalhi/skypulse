
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
select * from "iceberg"."silver"."flights" where observed_duration_min < 0

  
  
      
    ) dbt_internal_test