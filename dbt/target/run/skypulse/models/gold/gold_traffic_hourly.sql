
        
            delete from "iceberg"."gold"."traffic_hourly"
            where (
                hour_ts) in (
                select hour_ts
                from "iceberg"."gold"."traffic_hourly__dbt_tmp"
            );

        
    

    insert into "iceberg"."gold"."traffic_hourly" ("hour_ts", "region", "aircraft", "airborne_aircraft", "position_reports", "avg_airborne_altitude_ft", "avg_airborne_speed_kmh", "airlines")
    (
        select "hour_ts", "region", "aircraft", "airborne_aircraft", "position_reports", "avg_airborne_altitude_ft", "avg_airborne_speed_kmh", "airlines"
        from "iceberg"."gold"."traffic_hourly__dbt_tmp"
    )