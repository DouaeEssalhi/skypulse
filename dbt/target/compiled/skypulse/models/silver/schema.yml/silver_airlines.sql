
-- Fixture for silver_airlines
select try_cast('RAM' as varchar) as "icao_code", try_cast('Royal Air Maroc' as varchar) as "name", try_cast(null as varchar) as "iata_code", try_cast(null as varchar) as "callsign", try_cast('Morocco' as varchar) as "country", try_cast(null as boolean) as "active", try_cast(null as timestamp(6) with time zone) as "updated_at"