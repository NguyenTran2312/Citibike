{% macro mapping_poll_proof() %}
  {% set p = var('station_information_poll_proof', none) %}
  {% if not execute %}
    {{ return({'version': 1, 'snapshot_id': '1', 'poll_id': '__parse_only__',
               'collected_at': '1970-01-01 00:00:00.000000 UTC', 'station_ids': ['__parse_only__']}) }}
  {% endif %}
  {% if p is not mapping or p.get('version') != 1
        or not modules.re.fullmatch('[1-9][0-9]{0,18}', p.get('snapshot_id', '') | string)
        or p.get('snapshot_id') | int > 9223372036854775807
        or not modules.re.fullmatch('[A-Za-z0-9][A-Za-z0-9_-]{0,127}', p.get('poll_id', ''))
        or not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{6} UTC', p.get('collected_at', ''))
        or p.get('station_ids') is not sequence or p.get('station_ids') is string
        or p.get('station_ids') is mapping %}
    {{ exceptions.raise_compiler_error('MAPPING_REFUSED: run python -m models.station_mapping; a raw-bound poll proof is required') }}
  {% endif %}
  {% if p.station_ids | length == 0 or p.station_ids | length > 20000
        or p.station_ids | unique(case_sensitive=true) | list | length != p.station_ids | length %}
    {{ exceptions.raise_compiler_error('MAPPING_REFUSED: empty/duplicate/oversized raw station inventory') }}
  {% endif %}
  {% for station in p.station_ids %}
    {% if station is not string or not station | trim %}
      {{ exceptions.raise_compiler_error('MAPPING_REFUSED: invalid raw station ID') }}
    {% endif %}
  {% endfor %}
  {{ return(p) }}
{% endmacro %}

{% macro mapping_poll_rows() %}
  {% set p = mapping_poll_proof() %}
  select
    station_id, nullif(trim(short_name), '') as short_name,
    name, lat, lon, capacity, poll_id, collected_at
  from {{ source('silver', 'gbfs_station_information') }}
       for version as of {{ p.snapshot_id }}
  where poll_id = '{{ p.poll_id }}'
{% endmacro %}

{% macro mapping_guard(check_current=false) %}
  {% if not execute %}{{ return('') }}{% endif %}
  {% set p = mapping_poll_proof() %}
  {% set sql %}
    with expected(station_id) as (
      values {% for station in p.station_ids %}('{{ station | replace("'", "''") }}'){% if not loop.last %},{% endif %}{% endfor %}
    ), observed as ({{ mapping_poll_rows() }})
    select
      (select count(*) from observed),
      (select count(distinct station_id) from observed),
      (select count(*) from expected e where not exists
         (select 1 from observed o where o.station_id = e.station_id)),
      (select count(*) from observed o where not exists
         (select 1 from expected e where e.station_id = o.station_id)),
      (select count(*) from observed
         where collected_at is null or collected_at <> timestamp '{{ p.collected_at }}')
  {% endset %}
  {% set counts = run_query(sql).rows[0] %}
  {% if counts[0] != p.station_ids | length or counts[1] != p.station_ids | length
        or counts[2] != 0 or counts[3] != 0 or counts[4] != 0 %}
    {{ exceptions.raise_compiler_error('MAPPING_REFUSED: pinned Silver poll differs from raw inventory') }}
  {% endif %}
  {% if check_current %}
    {% set mismatch_sql %}
      with observed as ({{ mapping_poll_rows() }})
      select count(*) + abs((select count(*) from {{ ref('gbfs_station_information_current') }}) - {{ p.station_ids | length }}) from (
        (select station_id, short_name, name, lat, lon, capacity, poll_id, collected_at
         from {{ ref('gbfs_station_information_current') }}
         except
         select station_id, short_name, name, lat, lon, capacity, poll_id, collected_at from observed)
        union all
        (select station_id, short_name, name, lat, lon, capacity, poll_id, collected_at from observed
         except
         select station_id, short_name, name, lat, lon, capacity, poll_id, collected_at
         from {{ ref('gbfs_station_information_current') }})
      )
    {% endset %}
    {% if run_query(mismatch_sql).rows[0][0] != 0 %}
      {{ exceptions.raise_compiler_error('MAPPING_REFUSED: current projection is not the proven pinned poll; build it first') }}
    {% endif %}
  {% endif %}
  {{ return('select 1') }}
{% endmacro %}
