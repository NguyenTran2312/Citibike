{{ config(
    materialized='table_by_month',
    pre_hook=[
        'set session task_concurrency = 1',
        'set session max_drivers_per_task = 2',
        'set session initial_splits_per_node = 2'
    ],
    post_hook=[
        'reset session task_concurrency',
        'reset session max_drivers_per_task',
        'reset session initial_splits_per_node'
    ]
) }}

-- Grain: 1 dòng = station_id x trip_date x trip_hour x direction (docs/contracts.md 1.6).
-- Ngày và giờ là giờ địa phương New York, lấy nguyên từ Silver, không quy đổi múi giờ.
-- Mỗi hướng chỉ xét trạng thái DST của chính đầu đó: AMBIGUOUS và NONEXISTENT không được đếm.
-- station_id là ID của Trip History, giữ nguyên chuỗi; NULL là một nhóm riêng.
-- Dựng lại toàn bộ, mỗi truy vấn một tháng theo trip_date và một hướng (macros/table_by_month.sql) để
-- không vượt giới hạn bộ nhớ của Trino. Các session property ở trên giới hạn số luồng đọc file Silver
-- cùng lúc, vì mỗi luồng giữ một row group Parquet lớn trong bộ nhớ.

with trip_ends as (

    select
        start_station_id as station_id,
        start_date as trip_date,
        start_hour as trip_hour,
        'START' as direction
    from {{ source('silver', 'trips') }}
    where trip_validity in ('OK', 'UNCERTAIN')
      and started_tz_status = 'OK'

    union all

    select
        end_station_id as station_id,
        cast(ended_at_local as date) as trip_date,
        cast(hour(ended_at_local) as integer) as trip_hour,
        'END' as direction
    from {{ source('silver', 'trips') }}
    where trip_validity in ('OK', 'UNCERTAIN')
      and ended_tz_status = 'OK'

)

select
    station_id,
    trip_date,
    trip_hour,
    cast(direction as varchar) as direction,
    count(*) as trip_count
from trip_ends
group by 1, 2, 3, 4
