{# ICAO airline designator from a callsign: "RAM205" -> "RAM"; registrations -> null #}
{% macro airline_from_callsign(col) -%}
    nullif(regexp_extract({{ col }}, '^([A-Z]{3})[0-9]', 1), '')
{%- endmacro %}

{# Rough airspace region used by Gold tables (bounding boxes, not legal FIR borders) #}
{% macro region_of(lat, lon) -%}
    case
        when {{ lat }} between 27.6 and 35.95 and {{ lon }} between -13.2 and -1.0 then 'Morocco'
        when {{ lat }} >= 36 and {{ lon }} between -25 and 45 then 'Europe'
        when {{ lat }} < 36 and {{ lon }} between -1.0 and 40 then 'North Africa (other)'
        else 'Atlantic / other'
    end
{%- endmacro %}

{# Bronze rows that represent a live version of the record (not a delete marker) #}
{% macro is_live_version() -%}
    (__op in ('c', 'u', 'r') and coalesce(__deleted, 'false') = 'false')
{%- endmacro %}
