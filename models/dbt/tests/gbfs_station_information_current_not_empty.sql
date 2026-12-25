-- An empty station list would make the snapshot close every open mapping.
-- In `dbt build` this failure skips the snapshot and the bridge.
select 'no complete station_information poll' as problem
where not exists (select 1 from {{ ref('gbfs_station_information_current') }})
