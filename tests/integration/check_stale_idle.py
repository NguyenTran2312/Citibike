"""Default 30s cadence with real idle Kafka, fresh Kafka delivery and SIGTERM."""
import json
import os
import signal
import threading
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from test_active_alerts import IsolatedPostgresTest
from serving import latest_state_consumer as m


class TestIdleCadence(IsolatedPostgresTest):
    def test_idle_opens_fresh_kafka_update_closes_and_sigterm_joins_worker(self):
        bootstrap = os.environ["ACTIVE_ALERTS_TEST_KAFKA"]
        topic, group = "pr46-idle-" + uuid4().hex, "pr46-idle-" + uuid4().hex
        admin = AdminClient({"bootstrap.servers": bootstrap})
        admin.create_topics(
            [NewTopic(topic, num_partitions=1, replication_factor=1)]
        )[topic].result(timeout=20)
        with self.connect() as conn:
            # Below the default 300 s at the first sweep, above it at the second (30 s later).
            self.send(conn, last_reported=int(time.time()) - 290)
        producer = Producer({"bootstrap.servers": bootstrap})
        started, scans, errors = time.monotonic(), [], []
        stop = threading.Event()
        real_connect, real_sweep = psycopg.connect, m.refresh_stale_alerts

        def deliver_then_stop():
            try:
                if stop.wait(max(0, 35 - (time.monotonic() - started))):
                    return
                now = datetime.now(timezone.utc)
                payload = dict(station_id="s", poll_id="fresh", num_bikes_available=3,
                               num_docks_available=10, is_installed=True, is_renting=True,
                               is_returning=True, last_updated=int(now.timestamp()),
                               last_reported=int(now.timestamp()), collected_at=now.isoformat())
                producer.produce(topic, value=json.dumps(payload).encode(),
                                 on_delivery=lambda error, msg: errors.append(error) if error else None)
                if producer.flush(15):
                    raise RuntimeError("Fresh message did not reach isolated broker")
                if stop.wait(max(0, 65 - (time.monotonic() - started))):
                    return
            except BaseException as error:
                errors.append(error)
            os.kill(os.getpid(), signal.SIGTERM)

        def sweep(conn, threshold):
            real_sweep(conn, threshold)
            with real_connect(self.dsn) as reader:
                alerts = reader.execute("SELECT alert_type FROM active_alerts WHERE station_id='s'").fetchall()
            scans.append((round(time.monotonic() - started, 3), alerts))
            print("IDLE_SWEEP", scans[-1], flush=True)

        delivery = threading.Thread(target=deliver_then_stop)
        previous_handlers = {s: signal.getsignal(s) for s in [signal.SIGTERM, signal.SIGINT]}
        delivery.start()
        try:
            with patch.dict(os.environ, {"GBFS_STATUS_TOPIC": topic, "KAFKA_BOOTSTRAP_SERVERS": bootstrap, "KAFKA_GROUP_ID": group}), \
                 patch.object(m.psycopg, "connect", side_effect=lambda *a, **kw: real_connect(self.dsn, **kw)), \
                 patch.object(m, "refresh_stale_alerts", side_effect=sweep):
                m.main()
        finally:
            stop.set()
            delivery.join(2)
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
        self.assertEqual(errors, [])
        self.assertEqual(len(scans), 3, scans)
        self.assertEqual([alerts for _, alerts in scans], [[], [("STALE",)], []])
        self.assertTrue(all(29 <= b[0] - a[0] <= 32 for a, b in zip(scans, scans[1:])), scans)
        self.assertFalse(any(t.name == "stale-sweep" for t in threading.enumerate()))
        reader = Consumer({"bootstrap.servers": bootstrap, "group.id": group})
        try:
            self.assertEqual(reader.committed([TopicPartition(topic, 0)], timeout=10)[0].offset, 1)
        finally:
            reader.close()
        print("IDLE_TIMING", scans, "SIGTERM_EXIT", round(time.monotonic() - started, 3), flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
