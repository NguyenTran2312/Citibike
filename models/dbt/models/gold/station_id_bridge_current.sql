{{ config(materialized='table') }}

-- Grain: one row per mapping_key, that is
--   * one row per distinct Trip History station id (trip_station_id not null);
--     joining on trip_station_id can never multiply trips;
--   * one row per GBFS station that no trip id resolves to (trip_station_id null).
-- Policy: docs/station_mapping_policy.md
with trip_stations as (
    select start_station_id as trip_station_id
    from {{ source('silver', 'trips') }}
    where start_station_id is not null
    union
    select end_station_id
    from {{ source('silver', 'trips') }}
    where end_station_id is not null
),

gbfs as (
    select
        *,
        case
            when short_name is null then 0
            else count(*) over (partition by short_name)
        end as short_name_count
    from {{ ref('gbfs_station_information_current') }}
),

candidates as (
    select short_name, count(*) as candidate_count
    from gbfs
    where short_name is not null
    group by short_name
),

trip_rows as (
    select
        'TRIP:' || t.trip_station_id as mapping_key,
        t.trip_station_id,
        g.station_id as gbfs_station_id,
        c.short_name as gbfs_short_name,
        g.name as gbfs_station_name,
        g.lat as gbfs_lat,
        g.lon as gbfs_lon,
        coalesce(c.candidate_count, 0) as gbfs_candidate_count,
        case
            when c.candidate_count = 1 then 'MATCHED'
            when c.candidate_count > 1 then 'AMBIGUOUS'
            else 'UNMATCHED_TRIP'
        end as mapping_status
    from trip_stations t
    left join candidates c
        on trim(t.trip_station_id) = c.short_name
    -- Only a unique short_name resolves; nothing is picked among duplicates.
    left join gbfs g
        on c.short_name = g.short_name
        and g.short_name_count = 1
),

gbfs_rows as (
    select
        'GBFS:' || g.station_id as mapping_key,
        cast(null as varchar) as trip_station_id,
        g.station_id as gbfs_station_id,
        g.short_name as gbfs_short_name,
        g.name as gbfs_station_name,
        g.lat as gbfs_lat,
        g.lon as gbfs_lon,
        g.short_name_count as gbfs_candidate_count,
        case
            when g.short_name_count > 1 then 'AMBIGUOUS'
            else 'UNMATCHED_GBFS'
        end as mapping_status
    from gbfs g
    where not exists (
        select 1 from trip_rows t where t.gbfs_station_id = g.station_id
    )
)

select * from trip_rows
union all
select * from gbfs_rows
