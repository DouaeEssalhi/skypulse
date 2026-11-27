
    
    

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


