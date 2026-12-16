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


CREATE OR REPLACE VIEW public.station_live AS

WITH alerts AS (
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

    FROM public.active_alerts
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
