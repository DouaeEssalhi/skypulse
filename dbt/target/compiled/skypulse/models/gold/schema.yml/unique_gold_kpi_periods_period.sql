
    
    

select
    period as unique_field,
    count(*) as n_records

from "iceberg"."gold"."kpi_periods"
where period is not null
group by period
having count(*) > 1


