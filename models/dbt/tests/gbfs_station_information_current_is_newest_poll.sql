{{ config(severity='warn') }}
-- The newest poll was skipped as incomplete: the mapping is older than Silver.
select max(s.collected_at) as newest_poll, max(c.collected_at) as poll_used
from {{ source('silver', 'gbfs_station_information') }} s
cross join (
    select max(collected_at) as collected_at
    from {{ ref('gbfs_station_information_current') }}
) c
having max(s.collected_at) > max(c.collected_at)
