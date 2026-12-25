{{ config(materialized='table') }}

-- Grain: one row per GBFS station_id, all taken from ONE poll: the newest poll
-- holding at least `station_poll_min_completeness` of the largest poll's
-- stations. Taking the newest row per station instead would keep retired
-- stations forever, and a partly ingested poll would look like mass removal.
with polls as (
    select
        poll_id,
        max(collected_at) as collected_at,
        count(*) as station_count
    from {{ source('silver', 'gbfs_station_information') }}
    group by poll_id
),

complete_polls as (
    select poll_id, collected_at
    from polls
    where station_count
        >= {{ var('station_poll_min_completeness', 0.9) }} * (select max(station_count) from polls)
),

current_poll as (
    select poll_id
    from complete_polls
    order by collected_at desc, poll_id desc
    limit 1
)

select
    s.station_id,
    -- Text on purpose: '5000.1' and '5000.10' are different ids.
    nullif(trim(s.short_name), '') as short_name,
    s.name,
    s.lat,
    s.lon,
    s.capacity,
    s.poll_id,
    s.collected_at
from {{ source('silver', 'gbfs_station_information') }} s
inner join current_poll p on s.poll_id = p.poll_id
