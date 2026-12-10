import json
import logging
import os
import signal
import threading
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Consumer, Producer
from pydantic import ValidationError

from ingestion.gbfs.schemas import InvalidMessage, StationStatusMessage

logger = logging.getLogger(__name__)

UPSERT_STATION = """
INSERT INTO public.station_status_latest AS current_status (
    station_id, poll_id, num_bikes_available, num_docks_available,
    is_installed, is_renting, is_returning,
    last_updated, last_reported, collected_at
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s,
    to_timestamp(%s), to_timestamp(%s), %s
)
ON CONFLICT (station_id) DO UPDATE SET
    poll_id = EXCLUDED.poll_id,
    num_bikes_available = EXCLUDED.num_bikes_available,
    num_docks_available = EXCLUDED.num_docks_available,
    is_installed = EXCLUDED.is_installed,
    is_renting = EXCLUDED.is_renting,
    is_returning = EXCLUDED.is_returning,
    last_updated = EXCLUDED.last_updated,
    last_reported = EXCLUDED.last_reported,
    collected_at = EXCLUDED.collected_at
WHERE EXCLUDED.collected_at > current_status.collected_at
"""

# Lỗi do chính dữ liệu: ghi lại bao nhiêu lần cũng vẫn lỗi.
# Lỗi kết nối (OperationalError, ...) không nằm ở đây: để consumer dừng,
# Docker khởi động lại và offset chưa commit sẽ được đọc lại.
REJECTED_BY_DATABASE = (psycopg.DataError, psycopg.IntegrityError)


class Quarantine:
    """Gửi message hỏng sang gbfs.invalid và chờ broker xác nhận."""

    def __init__(self, topic, bootstrap_servers):
        self.topic = topic
        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "client.id": "citibike-latest-state-quarantine",
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 30000,
        })

    def send(self, message, error_type, error):
        invalid = InvalidMessage(
            source=message.topic(),
            error_type=error_type,
            error_message=str(error) or type(error).__name__,
            raw_payload=decode_payload(message.value()),
            detected_at=datetime.now(timezone.utc),
        )
        errors = []

        def on_delivery(delivery_error, _):
            if delivery_error is not None:
                errors.append(str(delivery_error))

        self.producer.produce(
            topic=self.topic,
            key=message.key(),
            value=invalid.model_dump_json().encode("utf-8"),
            # Vị trí gốc để tra lại; schema invalid không cho thêm trường.
            headers=[
                ("source_topic", message.topic().encode("utf-8")),
                ("source_partition", str(message.partition()).encode()),
                ("source_offset", str(message.offset()).encode()),
            ],
            on_delivery=on_delivery,
        )
        remaining = self.producer.flush(35)

        if errors or remaining:
            # Chưa cách ly được thì không được commit offset.
            raise RuntimeError(
                f"Không gửi được sang {self.topic}: "
                f"errors={errors}, remaining={remaining}"
            )

        logger.warning(
            "Đã chuyển message sang %s: error_type=%s partition=%s offset=%s",
            self.topic, error_type, message.partition(), message.offset(),
        )


def decode_payload(value):
    if value is None:
        return None
    try:
        return json.loads(value)
    except ValueError:
        return value.decode("utf-8", errors="replace")


STALE_SCAN_INTERVAL_SECONDS = 30
STALE_RETRY_SECONDS = 5

REFRESH_STALE_ALERTS = """
WITH station_age AS MATERIALIZED (
    SELECT station_id,
           COALESCE(
               now() - last_reported > make_interval(secs => %s),
               false
           ) AS is_stale
    FROM public.station_status_latest
    ORDER BY station_id
    FOR NO KEY UPDATE
),
closed AS (
    DELETE FROM public.active_alerts AS alert
    USING station_age AS station
    WHERE alert.station_id = station.station_id
      AND alert.alert_type = 'STALE'
      AND NOT station.is_stale
)
INSERT INTO public.active_alerts (station_id, alert_type, opened_at, updated_at)
SELECT station_id, 'STALE', now(), now()
FROM station_age
WHERE is_stale
ON CONFLICT (station_id, alert_type) DO UPDATE SET
    updated_at = EXCLUDED.updated_at
"""


def refresh_stale_alerts(connection, stale_after_seconds):
    with connection.transaction():
        connection.execute(REFRESH_STALE_ALERTS, (stale_after_seconds,))


class StaleSweepWorker:
    """Own the sweep connection and clock independently of all Kafka calls."""

    def __init__(self, stale_after_seconds):
        self.stale_after_seconds = stale_after_seconds
        self._stop = threading.Event()
        self._failure = None
        self._thread = threading.Thread(target=self._run, name="stale-sweep")

    def start(self):
        self._thread.start()

    def check(self):
        if self._failure is not None:
            raise RuntimeError("STALE sweep worker terminated") from self._failure

    def stop(self):
        self._stop.set()
        if self._thread.ident is not None:
            self._thread.join()

    def _run(self):
        connection = None
        try:
            while not self._stop.is_set():
                started = time.monotonic()
                try:
                    if connection is None:
                        # Autocommit leaves no idle outer transaction: each sweep
                        # gets a fresh snapshot/time and releases locks on exit.
                        connection = psycopg.connect(
                            connect_timeout=10, autocommit=True,
                            application_name="citibike-stale-sweep",
                            options="-c statement_timeout=10000 -c lock_timeout=5000",
                            keepalives=1, keepalives_idle=10,
                            keepalives_interval=5, keepalives_count=2,
                            tcp_user_timeout=10000,
                        )
                        connection.isolation_level = psycopg.IsolationLevel.READ_COMMITTED
                    refresh_stale_alerts(connection, self.stale_after_seconds)
                    logger.info("STALE sweep committed in %.3fs", time.monotonic() - started)
                    delay = max(0, started + STALE_SCAN_INTERVAL_SECONDS - time.monotonic())
                except Exception:
                    # transaction() has already rolled back SQL failures. An
                    # explicit rollback also covers a failed connection/session.
                    logger.exception("STALE sweep failed; reconnecting in %ss", STALE_RETRY_SECONDS)
                    if connection is not None:
                        try:
                            connection.rollback()
                        except Exception:
                            logger.exception("STALE sweep rollback failed")
                        finally:
                            connection.close()
                            connection = None
                    delay = STALE_RETRY_SECONDS
                # Start-to-start cadence; Event.wait makes idle shutdown prompt.
                self._stop.wait(delay)
        except BaseException as error:
            self._failure = error
            # Visible immediately, even if the consumer is inside a Kafka call.
            logger.critical("STALE sweep worker terminated", exc_info=True)
        finally:
            if connection is not None:
                try:
                    connection.close()
                except BaseException as error:
                    self._failure = error
                    logger.critical("STALE sweep connection cleanup failed", exc_info=True)


def sync_stock_alerts(connection, status):
    threshold = int(os.getenv("LOW_BIKES_THRESHOLD", "2"))
    bikes = status.num_bikes_available

    conditions = {
        "LOW_BIKES": 0 < bikes <= threshold,
        "EMPTY": bikes == 0 and status.is_renting,
        "UNAVAILABLE": not (
            status.is_installed and status.is_renting and status.is_returning
        ),
    }

    for alert_type, active in conditions.items():
        if active:
            connection.execute(
                """
                INSERT INTO public.active_alerts (
                    station_id, alert_type, opened_at, updated_at
                )
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (station_id, alert_type) DO UPDATE SET
                    updated_at = EXCLUDED.updated_at
                """,
                (
                    status.station_id,
                    alert_type,
                    status.collected_at,
                    status.collected_at,
                ),
            )
        else:
            connection.execute(
                """
                DELETE FROM public.active_alerts
                WHERE station_id = %s AND alert_type = %s
                """,
                (status.station_id, alert_type),
            )


def process_message(message, connection, quarantine):
    """Trả về "upserted" hoặc "quarantined"; lỗi kết nối được ném ra ngoài."""
    try:
        status = StationStatusMessage.model_validate_json(message.value() or b"")
    except ValidationError as error:
        quarantine.send(message, "CONSUMER_VALIDATION_ERROR", error)
        return "quarantined"

    upsert_executed = False
    try:
        with connection.transaction():
            result = connection.execute(UPSERT_STATION, (
                status.station_id,
                status.poll_id,
                status.num_bikes_available,
                status.num_docks_available,
                status.is_installed,
                status.is_renting,
                status.is_returning,
                status.last_updated,
                status.last_reported,
                status.collected_at,
            ))
            upsert_executed = True

            if result.rowcount == 1:
                sync_stock_alerts(connection, status)
    except REJECTED_BY_DATABASE as error:
        if upsert_executed:
            raise
        quarantine.send(message, "DATABASE_REJECTED", error)
        return "quarantined"

    return "upserted"



def main() -> None:
    running = True

    def stop(signum, frame):
        nonlocal running
        logger.info("Nhận %s, đang dừng consumer", signal.Signals(signum).name)
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    stale_after_seconds = int(os.getenv("STALE_AFTER_SECONDS", "180"))
    if stale_after_seconds <= 0:
        raise ValueError("STALE_AFTER_SECONDS phải lớn hơn 0")

    topic = os.environ["GBFS_STATUS_TOPIC"]
    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": os.environ["KAFKA_GROUP_ID"],
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    sweeper = None
    try:
        quarantine = Quarantine(
            os.getenv("GBFS_INVALID_TOPIC", "gbfs.invalid"),
            bootstrap_servers,
        )
        # psycopg lấy cấu hình kết nối từ các biến PG* trong Compose.
        with psycopg.connect(connect_timeout=10) as connection:
            sweeper = StaleSweepWorker(stale_after_seconds)
            sweeper.start()
            consumer.subscribe([topic])
            logger.info("Đang đọc topic %s", topic)

            while running:
                sweeper.check()
                message = consumer.poll(1.0)
                sweeper.check()
                if message is None:
                    continue
                if message.error() is not None:
                    raise RuntimeError(f"Lỗi đọc Kafka: {message.error()}")

                process_message(message, connection, quarantine)
                sweeper.check()

                # Chỉ commit sau khi PostgreSQL đã commit,
                # hoặc message hỏng đã được broker xác nhận ở gbfs.invalid.
                offsets = consumer.commit(message=message, asynchronous=False)
                for offset in offsets:
                    if offset.error is not None:
                        raise RuntimeError(f"Lỗi commit Kafka offset: {offset.error}")
    finally:
        try:
            # Kafka close may also block: keep STALE alive until it returns.
            consumer.close()
        finally:
            if sweeper is not None:
                sweeper.stop()
                sweeper.check()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
