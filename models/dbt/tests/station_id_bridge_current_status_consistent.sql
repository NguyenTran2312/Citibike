-- mapping_status must agree with the ids and the candidate count on the row.
select *
from {{ ref('station_id_bridge_current') }}
where not coalesce(
    case mapping_status
        when 'MATCHED' then
            trip_station_id is not null and gbfs_station_id is not null
            and trim(trip_station_id) = gbfs_short_name and gbfs_candidate_count = 1
        when 'UNMATCHED_TRIP' then
            trip_station_id is not null and gbfs_station_id is null and gbfs_candidate_count = 0
        when 'UNMATCHED_GBFS' then
            trip_station_id is null and gbfs_station_id is not null and gbfs_candidate_count <= 1
        when 'AMBIGUOUS' then
            (trip_station_id is null) <> (gbfs_station_id is null) and gbfs_candidate_count > 1
    end, false)
