{# Local months that own at least one trip end, oldest first, as 'YYYY-MM-01'.
   Months follow each end's own date, not the source file: a trip can start on
   31 December and still belong to the January archive. #}
{% macro silver_trip_months() %}
  {% set rows = run_query(
      "select distinct cast(date_trunc('month', trip_date) as varchar) as month_start from ("
      ~ " select start_date as trip_date from " ~ source('silver', 'trips')
      ~ " union all select cast(ended_at_local as date) from " ~ source('silver', 'trips')
      ~ ") where trip_date is not null order by 1").rows %}
  {{ return(rows | map(attribute=0) | list) }}
{% endmacro %}

{% macro in_month(column, month_start) -%}
  {{ column }} >= date '{{ month_start }}' and {{ column }} < date '{{ month_start }}' + interval '1' month
{%- endmacro %}

{# Full rebuild of a model with trip_date and direction columns, one local month
   and one direction per query. Trino pushes both filters below the GROUP BY and
   drops the other direction's scan, so memory follows the largest month of one
   direction instead of the whole history. Every query writes to the
   intermediate table; the published table is replaced only after the last one,
   so readers never see a partial build and a rerun never adds to old counts.
   Silver must not change during the build (one writer at a time). #}
{% materialization table_by_month, adapter='trino' %}
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set intermediate_relation = make_intermediate_relation(target_relation) -%}
  {%- set backup_relation = make_backup_relation(target_relation, 'table' if existing_relation is none else existing_relation.type) -%}

  {# Left over from an earlier failed build. #}
  {{ drop_relation_if_exists(load_cached_relation(intermediate_relation)) }}
  {{ drop_relation_if_exists(load_cached_relation(backup_relation)) }}

  {{ run_hooks(pre_hooks) }}

  {%- set months = silver_trip_months() -%}
  {% call statement('main') -%}
    {{ create_table_as(False, intermediate_relation, 'select * from (' ~ sql ~ '\n) where false') }}
  {%- endcall %}
  {% for month in months %}
    {% do log('station metrics month ' ~ loop.index ~ '/' ~ (months | length) ~ ': ' ~ month[:7], info=True) %}
    {% for direction in ['START', 'END'] %}
      {% call statement('main') -%}
        insert into {{ intermediate_relation }}
        select * from (
          {{ sql }}
        ) where {{ in_month('trip_date', month) }} and direction = '{{ direction }}'
      {%- endcall %}
    {% endfor %}
  {% endfor %}

  {% if existing_relation is not none %}
    {{ adapter.rename_relation(existing_relation, backup_relation) }}
  {% endif %}
  {{ adapter.rename_relation(intermediate_relation, target_relation) }}
  {{ drop_relation_if_exists(backup_relation) }}

  {% do persist_docs(target_relation, model) %}
  {% do apply_grants(target_relation, config.get('grants'), should_revoke=should_revoke(existing_relation, full_refresh_mode=True)) %}

  {{ run_hooks(post_hooks) }}
  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
