{% snapshot station_mapping_snapshot %}

{#
  SCD2 of the GBFS side of the mapping: one open row per GBFS station_id.
  A changed short_name closes the old row and opens a new one; a station absent
  from the current poll is closed (hard_deletes) and reopened if it comes back.
  dbt_valid_from is the poll's collected_at, not the dbt run time.
#}
{{
    config(
        unique_key='station_id',
        pre_hook="{{ mapping_guard(true) }}",
        strategy='check',
        check_cols=['short_name'],
        updated_at='collected_at',
        hard_deletes='invalidate'
    )
}}

select
    station_id,
    short_name,
    name,
    poll_id,
    collected_at
from {{ ref('gbfs_station_information_current') }}

{% endsnapshot %}
