{{ config(severity='warn') }}
-- Overlapping periods. Can legitimately appear when a removed station returns in
-- a poll collected before the dbt run that closed it (closing uses run time).
select * from (
    select
        station_id, dbt_valid_from, dbt_valid_to,
        lead(dbt_valid_from) over (partition by station_id order by dbt_valid_from) as next_valid_from
    from {{ ref('station_mapping_snapshot') }}
)
where next_valid_from is not null
  and (dbt_valid_to is null or dbt_valid_to > next_valid_from)
