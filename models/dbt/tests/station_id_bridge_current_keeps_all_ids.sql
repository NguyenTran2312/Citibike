-- No Trip History id and no current GBFS station may be dropped or invented.
with trip_ids as (
    select start_station_id as id from {{ source('silver', 'trips') }} where start_station_id is not null
    union
    select end_station_id from {{ source('silver', 'trips') }} where end_station_id is not null
),
bridge as (select * from {{ ref('station_id_bridge_current') }}),
gbfs as (select station_id as id from {{ ref('gbfs_station_information_current') }})

select 'trip id missing from bridge' as problem, id from trip_ids
where id not in (select trip_station_id from bridge where trip_station_id is not null)
union all
select 'trip id not in silver.trips', trip_station_id from bridge
where trip_station_id is not null and trip_station_id not in (select id from trip_ids)
union all
select 'gbfs station missing from bridge', id from gbfs
where id not in (select gbfs_station_id from bridge where gbfs_station_id is not null)
union all
select 'gbfs station not in current poll', gbfs_station_id from bridge
where gbfs_station_id is not null and gbfs_station_id not in (select id from gbfs)
