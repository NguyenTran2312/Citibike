{{ config(severity='warn') }}
-- Share of trip ends (START and END, station id present) that resolve to one
-- GBFS station. The 0.95 default is provisional (2026-01 measured 0.965).
with trip_ends as (
    select start_station_id as station_id from {{ source('silver', 'trips') }}
    union all
    select end_station_id from {{ source('silver', 'trips') }}
),
rate as (
    select
        count(*) as trip_ends,
        count_if(b.mapping_status = 'MATCHED') as matched,
        cast(count_if(b.mapping_status = 'MATCHED') as double) / nullif(count(*), 0) as match_rate
    from trip_ends t
    left join {{ ref('station_id_bridge_current') }} b on t.station_id = b.trip_station_id
    where t.station_id is not null
)
select * from rate
where match_rate < {{ var('station_mapping_min_match_rate', 0.95) }}
