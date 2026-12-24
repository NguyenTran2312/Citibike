BEGIN;

CREATE TABLE IF NOT EXISTS public.station_information_latest (
    station_id TEXT PRIMARY KEY,
    poll_id TEXT NOT NULL,
    name TEXT NOT NULL,

    lat DOUBLE PRECISION NOT NULL
        CHECK (lat BETWEEN -90 AND 90),

    lon DOUBLE PRECISION NOT NULL
        CHECK (lon BETWEEN -180 AND 180),

    capacity INTEGER
        CHECK (capacity >= 0),

    last_updated TIMESTAMPTZ NOT NULL,
    collected_at TIMESTAMPTZ NOT NULL
);


-- STALE được tính tại lúc truy vấn (A2, docs/contracts.md mục 1.7), không lấy từ
-- active_alerts: khi latest-state-consumer dừng thì không còn ai ghi hoặc xóa dòng
-- STALE. Dòng STALE trong active_alerts (cũ tối đa một lượt quét 30 giây) bị bỏ qua,
-- nên is_stale, severity và alert_list luôn khớp nhau. last_reported NULL hoặc ở
-- tương lai không phải STALE nhưng cũng không được coi là mới: severity 5.
--
-- Giữ nguyên tên, thứ tự và kiểu cột để CREATE OR REPLACE chạy được trên View cũ.
CREATE OR REPLACE VIEW public.station_live AS

WITH settings AS (
    -- Phải bằng STALE_AFTER_SECONDS của latest-state-consumer: PostgreSQL không đọc
    -- được biến môi trường đó. Đổi biến thì sửa số này và chạy lại file.
    SELECT make_interval(secs => 300) AS stale_after
),

observed AS (
    SELECT
        station_id,
        COALESCE(NOW() - last_reported > stale_after, FALSE) AS stale
    FROM public.station_status_latest
    CROSS JOIN settings
),

open_alerts AS (
    SELECT station_id, alert_type
    FROM public.active_alerts
    WHERE alert_type <> 'STALE'

    UNION ALL

    SELECT station_id, 'STALE'
    FROM observed
    WHERE stale
),

alerts AS (
    SELECT
        station_id,

        string_agg(
            alert_type,
            ', ' ORDER BY alert_type
        ) AS alert_list,

        bool_or(alert_type = 'STALE') AS stale,
        bool_or(alert_type = 'UNAVAILABLE') AS unavailable,
        bool_or(alert_type = 'EMPTY') AS empty_station,
        bool_or(alert_type = 'LOW_BIKES') AS low_bikes

    FROM open_alerts
    GROUP BY station_id
)

SELECT
    s.*,

    i.name,
    i.lat,
    i.lon,
    i.capacity,
    i.collected_at AS info_collected_at,

    a.alert_list,

    COALESCE(a.stale, FALSE) AS is_stale,

    CASE
        WHEN s.last_reported IS NULL
            OR s.last_reported > NOW() THEN 5
        WHEN a.stale THEN 4
        WHEN a.unavailable THEN 3
        WHEN a.empty_station THEN 2
        WHEN a.low_bikes THEN 1
        ELSE 0
    END AS severity

FROM public.station_status_latest s

LEFT JOIN public.station_information_latest i
    ON s.station_id = i.station_id

LEFT JOIN alerts a
    ON s.station_id = a.station_id;

COMMIT;
