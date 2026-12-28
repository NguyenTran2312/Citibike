{{ config(materialized='table', pre_hook="{{ mapping_guard() }}") }}

-- Exact raw-bound poll, read from an immutable Silver snapshot.
-- No population ratio is treated as proof that ingestion finished.
{{ mapping_poll_rows() }}
