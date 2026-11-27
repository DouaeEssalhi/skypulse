
    
    

select
    icao_code as unique_field,
    count(*) as n_records

from "iceberg"."silver"."airlines"
where icao_code is not null
group by icao_code
having count(*) > 1


