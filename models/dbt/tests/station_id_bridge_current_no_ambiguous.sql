{{ config(severity='warn') }}
-- short_name shared by several GBFS stations: needs a person to look at it.
select * from {{ ref('station_id_bridge_current') }}
where mapping_status = 'AMBIGUOUS'
