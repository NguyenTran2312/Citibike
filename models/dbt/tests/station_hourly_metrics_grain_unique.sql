-- One row per station x date x hour x direction. GROUP BY puts NULL station ids
-- in one group, so the "missing station" rows are checked too.
select station_id, trip_date, trip_hour, direction, count(*) as row_count
from {{ ref('station_hourly_metrics') }}
group by station_id, trip_date, trip_hour, direction
having count(*) > 1
