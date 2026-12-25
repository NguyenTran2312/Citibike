-- At most one open row per station, and every closed period has positive length.
select station_id, 'more than one open row' as problem
from {{ ref('station_mapping_snapshot') }}
where dbt_valid_to is null
group by station_id
having count(*) > 1
union all
select station_id, 'closed before it opened'
from {{ ref('station_mapping_snapshot') }}
where dbt_valid_to <= dbt_valid_from
