-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."silver"."flights" as DBT_INTERNAL_DEST
            using "iceberg"."silver"."flights__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.flight_id = DBT_INTERNAL_DEST.flight_id
            )

        
        when matched then update set
            "flight_id" = DBT_INTERNAL_SOURCE."flight_id","icao24" = DBT_INTERNAL_SOURCE."icao24","callsign" = DBT_INTERNAL_SOURCE."callsign","airline_icao" = DBT_INTERNAL_SOURCE."airline_icao","airline_name" = DBT_INTERNAL_SOURCE."airline_name","airline_country" = DBT_INTERNAL_SOURCE."airline_country","status" = DBT_INTERNAL_SOURCE."status","departure_airport" = DBT_INTERNAL_SOURCE."departure_airport","departure_airport_name" = DBT_INTERNAL_SOURCE."departure_airport_name","departure_city" = DBT_INTERNAL_SOURCE."departure_city","departure_country" = DBT_INTERNAL_SOURCE."departure_country","arrival_airport" = DBT_INTERNAL_SOURCE."arrival_airport","arrival_airport_name" = DBT_INTERNAL_SOURCE."arrival_airport_name","arrival_city" = DBT_INTERNAL_SOURCE."arrival_city","arrival_country" = DBT_INTERNAL_SOURCE."arrival_country","route" = DBT_INTERNAL_SOURCE."route","first_seen" = DBT_INTERNAL_SOURCE."first_seen","takeoff_at" = DBT_INTERNAL_SOURCE."takeoff_at","landed_at" = DBT_INTERNAL_SOURCE."landed_at","last_seen" = DBT_INTERNAL_SOURCE."last_seen","observed_duration_min" = DBT_INTERNAL_SOURCE."observed_duration_min","is_complete" = DBT_INTERNAL_SOURCE."is_complete","max_altitude_ft" = DBT_INTERNAL_SOURCE."max_altitude_ft","cdc_source_ts_ms" = DBT_INTERNAL_SOURCE."cdc_source_ts_ms"
        

        when not matched then insert
            ("flight_id", "icao24", "callsign", "airline_icao", "airline_name", "airline_country", "status", "departure_airport", "departure_airport_name", "departure_city", "departure_country", "arrival_airport", "arrival_airport_name", "arrival_city", "arrival_country", "route", "first_seen", "takeoff_at", "landed_at", "last_seen", "observed_duration_min", "is_complete", "max_altitude_ft", "cdc_source_ts_ms")
        values
            (DBT_INTERNAL_SOURCE."flight_id", DBT_INTERNAL_SOURCE."icao24", DBT_INTERNAL_SOURCE."callsign", DBT_INTERNAL_SOURCE."airline_icao", DBT_INTERNAL_SOURCE."airline_name", DBT_INTERNAL_SOURCE."airline_country", DBT_INTERNAL_SOURCE."status", DBT_INTERNAL_SOURCE."departure_airport", DBT_INTERNAL_SOURCE."departure_airport_name", DBT_INTERNAL_SOURCE."departure_city", DBT_INTERNAL_SOURCE."departure_country", DBT_INTERNAL_SOURCE."arrival_airport", DBT_INTERNAL_SOURCE."arrival_airport_name", DBT_INTERNAL_SOURCE."arrival_city", DBT_INTERNAL_SOURCE."arrival_country", DBT_INTERNAL_SOURCE."route", DBT_INTERNAL_SOURCE."first_seen", DBT_INTERNAL_SOURCE."takeoff_at", DBT_INTERNAL_SOURCE."landed_at", DBT_INTERNAL_SOURCE."last_seen", DBT_INTERNAL_SOURCE."observed_duration_min", DBT_INTERNAL_SOURCE."is_complete", DBT_INTERNAL_SOURCE."max_altitude_ft", DBT_INTERNAL_SOURCE."cdc_source_ts_ms")

    
