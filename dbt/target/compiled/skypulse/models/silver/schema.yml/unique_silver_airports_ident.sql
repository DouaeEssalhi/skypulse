
    
    

select
    ident as unique_field,
    count(*) as n_records

from "iceberg"."silver"."airports"
where ident is not null
group by ident
having count(*) > 1


