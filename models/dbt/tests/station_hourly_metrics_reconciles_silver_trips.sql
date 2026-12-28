-- Every countable trip end in silver.trips is in Gold exactly once, per
-- direction and New York local date. A trip end counts when the trip is OK or
-- UNCERTAIN and the clock time of that same end is OK (docs/contracts.md 1.6).
with silver as (
    select 'START' as direction, start_date as trip_date, count(*) as trips
    from {{ source('silver', 'trips') }}
    where trip_validity in ('OK', 'UNCERTAIN')
      and started_tz_status = 'OK'
    group by start_date
    union all
    select 'END', cast(ended_at_local as date), count(*)
    from {{ source('silver', 'trips') }}
    where trip_validity in ('OK', 'UNCERTAIN')
      and ended_tz_status = 'OK'
    group by cast(ended_at_local as date)
),
gold as (
    select direction, trip_date, sum(trip_count) as trips
    from {{ ref('station_hourly_metrics') }}
    group by direction, trip_date
)
select
    coalesce(s.direction, g.direction) as direction,
    coalesce(s.trip_date, g.trip_date) as trip_date,
    s.trips as silver_trips,
    g.trips as gold_trips
from silver s
full outer join gold g on s.direction = g.direction and s.trip_date = g.trip_date
where s.trips is distinct from g.trips
