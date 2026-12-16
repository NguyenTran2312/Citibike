import logging
import os
import signal

import psycopg
from confluent_kafka import Consumer
from pydantic import ValidationError

from ingestion.gbfs.schemas import StationInformationMessage
from serving.latest_state_consumer import (
    Quarantine,
    REJECTED_BY_DATABASE,
)


logger = logging.getLogger(__name__)


UPSERT = """
INSERT INTO public.station_information_latest AS info (
    station_id,
    poll_id,
    name,
    lat,
    lon,
    capacity,
    last_updated,
    collected_at
)
VALUES (
    %s, %s, %s, %s, %s, %s,
    to_timestamp(%s), %s
)
ON CONFLICT (station_id) DO UPDATE SET
    poll_id = EXCLUDED.poll_id,
    name = EXCLUDED.name,
    lat = EXCLUDED.lat,
    lon = EXCLUDED.lon,
    capacity = EXCLUDED.capacity,
    last_updated = EXCLUDED.last_updated,
    collected_at = EXCLUDED.collected_at
WHERE EXCLUDED.collected_at > info.collected_at
"""


def process_information(message, connection, quarantine):
    try:
        row = StationInformationMessage.model_validate_json(
            message.value() or b""
        )

        with connection.transaction():
            connection.execute(
                UPSERT,
                (
                    row.station_id,
                    row.poll_id,
                    row.name,
                    row.lat,
                    row.lon,
                    row.capacity,
                    row.last_updated,
                    row.collected_at,
                ),
            )

    except ValidationError as error:
        quarantine.send(
            message,
            "CONSUMER_VALIDATION_ERROR",
            error,
        )

    except REJECTED_BY_DATABASE as error:
        quarantine.send(
            message,
            "DATABASE_REJECTED",
            error,
        )


def main():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ["GBFS_INFORMATION_TOPIC"]

    quarantine = Quarantine(
        os.environ["GBFS_INVALID_TOPIC"],
        servers,
    )

    consumer = Consumer({
        "bootstrap.servers": servers,
        "group.id": os.environ["KAFKA_GROUP_ID"],
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })

    try:
        with psycopg.connect(
            connect_timeout=10,
            autocommit=True,
        ) as connection:

            connection.execute(
                "SELECT station_id "
                "FROM public.station_information_latest "
                "LIMIT 0"
            )

            consumer.subscribe([topic])

            logger.info("Đang đọc topic %s", topic)

            while running:
                message = consumer.poll(1.0)

                if message is None:
                    continue

                if message.error() is not None:
                    raise RuntimeError(str(message.error()))

                process_information(
                    message,
                    connection,
                    quarantine,
                )

                # Commit offset sau khi xử lý thành công.
                offsets = consumer.commit(
                    message=message,
                    asynchronous=False,
                )

                for result in offsets:
                    if result.error is not None:
                        raise RuntimeError(str(result.error))

    finally:
        consumer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
