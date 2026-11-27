-- back compat for old kwarg name
  
  
        
            
                
                
            
                
                
            
        

        

        merge into "iceberg"."silver"."positions" as DBT_INTERNAL_DEST
            using "iceberg"."silver"."positions__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                    DBT_INTERNAL_SOURCE.icao24 = DBT_INTERNAL_DEST.icao24
                ) and (
                    DBT_INTERNAL_SOURCE.position_ts = DBT_INTERNAL_DEST.position_ts
                )

        
        when matched then update set
            "icao24" = DBT_INTERNAL_SOURCE."icao24","position_ts" = DBT_INTERNAL_SOURCE."position_ts","callsign" = DBT_INTERNAL_SOURCE."callsign","airline_icao" = DBT_INTERNAL_SOURCE."airline_icao","origin_country" = DBT_INTERNAL_SOURCE."origin_country","latitude" = DBT_INTERNAL_SOURCE."latitude","longitude" = DBT_INTERNAL_SOURCE."longitude","altitude_m" = DBT_INTERNAL_SOURCE."altitude_m","altitude_ft" = DBT_INTERNAL_SOURCE."altitude_ft","speed_kmh" = DBT_INTERNAL_SOURCE."speed_kmh","heading_deg" = DBT_INTERNAL_SOURCE."heading_deg","vertical_rate_ms" = DBT_INTERNAL_SOURCE."vertical_rate_ms","on_ground" = DBT_INTERNAL_SOURCE."on_ground","squawk" = DBT_INTERNAL_SOURCE."squawk","is_emergency" = DBT_INTERNAL_SOURCE."is_emergency","region" = DBT_INTERNAL_SOURCE."region","cdc_committed_at" = DBT_INTERNAL_SOURCE."cdc_committed_at","cdc_lsn" = DBT_INTERNAL_SOURCE."cdc_lsn"
        

        when not matched then insert
            ("icao24", "position_ts", "callsign", "airline_icao", "origin_country", "latitude", "longitude", "altitude_m", "altitude_ft", "speed_kmh", "heading_deg", "vertical_rate_ms", "on_ground", "squawk", "is_emergency", "region", "cdc_committed_at", "cdc_lsn")
        values
            (DBT_INTERNAL_SOURCE."icao24", DBT_INTERNAL_SOURCE."position_ts", DBT_INTERNAL_SOURCE."callsign", DBT_INTERNAL_SOURCE."airline_icao", DBT_INTERNAL_SOURCE."origin_country", DBT_INTERNAL_SOURCE."latitude", DBT_INTERNAL_SOURCE."longitude", DBT_INTERNAL_SOURCE."altitude_m", DBT_INTERNAL_SOURCE."altitude_ft", DBT_INTERNAL_SOURCE."speed_kmh", DBT_INTERNAL_SOURCE."heading_deg", DBT_INTERNAL_SOURCE."vertical_rate_ms", DBT_INTERNAL_SOURCE."on_ground", DBT_INTERNAL_SOURCE."squawk", DBT_INTERNAL_SOURCE."is_emergency", DBT_INTERNAL_SOURCE."region", DBT_INTERNAL_SOURCE."cdc_committed_at", DBT_INTERNAL_SOURCE."cdc_lsn")

    
