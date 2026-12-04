import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import psycopg

from serving.latest_state_consumer import process_message, refresh_stale_alerts

station_id = f"str05b-test-{uuid4()}"
start = datetime.now(timezone.utc)
quarantine = Mock()

with psycopg.connect() as conn, conn.transaction(force_rollback=True):
    def send(bikes, second, renting=True, installed=True, returning=True):
        collected_at = start + timedelta(seconds=second)
        timestamp = int(collected_at.timestamp())
        payload = {
            "poll_id": f"str05b-poll-{second}",
            "station_id": station_id,
            "num_bikes_available": bikes,
            "num_docks_available": 10,
            "is_installed": installed,
            "is_renting": renting,
            "is_returning": returning,
            "last_updated": timestamp,
            "last_reported": timestamp,
            "collected_at": collected_at.isoformat(),
            "schema_version": 1,
        }
        message = SimpleNamespace(value=lambda: json.dumps(payload).encode())
        assert process_message(message, conn, quarantine) == "upserted"

    def alerts():
        return conn.execute(
            """
            SELECT alert_type, opened_at, updated_at
            FROM public.active_alerts
            WHERE station_id = %s
            ORDER BY alert_type
            """,
            (station_id,),
        ).fetchall()

    send(3, 0)
    assert alerts() == []
    print("PASS: 3 xe không mở cảnh báo")

    send(2, 1)
    first = alerts()
    assert [row[0] for row in first] == ["LOW_BIKES"]
    print("PASS: 2 xe mở LOW_BIKES")

    send(2, 1)
    send(0, 0)
    assert alerts() == first
    print("PASS: replay và message cũ giữ nguyên cảnh báo")

    send(1, 2)
    low = alerts()
    assert len(low) == 1 and low[0][0] == "LOW_BIKES"
    assert low[0][1] == first[0][1] and low[0][2] > first[0][2]
    print("PASS: giữ opened_at và tăng updated_at")

    send(3, 3)
    assert alerts() == []
    print("PASS: tăng lên 3 xe đóng LOW_BIKES")

    send(0, 4)
    assert [row[0] for row in alerts()] == ["EMPTY"]
    print("PASS: 0 xe và còn cho thuê mở EMPTY")

    send(0, 5, renting=False)
    assert [row[0] for row in alerts()] == ["UNAVAILABLE"]
    print("PASS: ngừng cho thuê đóng EMPTY và mở UNAVAILABLE")

    send(3, 6)
    assert alerts() == []
    print("PASS: hoạt động trở lại đóng UNAVAILABLE")

    send(3, 7, installed=False)
    assert [row[0] for row in alerts()] == ["UNAVAILABLE"]
    send(3, 8, returning=False)
    assert [row[0] for row in alerts()] == ["UNAVAILABLE"]
    send(3, 9)
    assert alerts() == []
    print("PASS: chưa lắp đặt hoặc ngừng nhận trả đều mở UNAVAILABLE")

    conn.execute(
        """
        UPDATE public.station_status_latest
        SET last_reported = now() - interval '180 seconds'
        WHERE station_id = %s
        """,
        (station_id,),
    )
    refresh_stale_alerts(conn, 180)
    assert alerts() == []
    print("PASS: đúng 180 giây chưa mở STALE")

    refresh_stale_alerts(conn, 179)
    stale = alerts()
    assert [row[0] for row in stale] == ["STALE"]
    refresh_stale_alerts(conn, 179)
    assert alerts() == stale
    print("PASS: quá ngưỡng mở STALE dù không có message mới")

    send(3, 10)
    refresh_stale_alerts(conn, 180)
    assert alerts() == []
    quarantine.send.assert_not_called()
    print("PASS: báo cáo mới đóng STALE")
