-- One row per station x date x hour x direction. GROUP BY puts NULL station ids
-- in one group, so the "missing station" rows are checked too. Each month is its
-- own query: one GROUP BY over the whole history exceeds Trino's memory limit.
-- trip_date is part of the grain, so a duplicate can never span two months.
{% set gold = ref('station_hourly_metrics') %}
{% set checked = [] %}
{% if execute and flags.WHICH in ('build', 'test') %}
  {% for month in run_query("select distinct cast(date_trunc('month', trip_date) as varchar) from " ~ gold ~ " where trip_date is not null order by 1").rows %}
    {% set duplicates = run_query(
        "select count(*) from (select 1 from " ~ gold ~ " where " ~ in_month('trip_date', month[0])
        ~ " group by station_id, trip_date, trip_hour, direction having count(*) > 1)").rows[0][0] %}
    {% do checked.append("('" ~ month[0] ~ "', " ~ duplicates ~ ")") %}
  {% endfor %}
{% endif %}
select month_start, duplicate_keys
from (values {{ (checked or ["('none', 0)"]) | join(', ') }}) as t(month_start, duplicate_keys)
where duplicate_keys > 0
