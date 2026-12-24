"""Real clock, real PostgreSQL, real default-timeout librdkafka commit failure.

Only record delivery is scripted (t=29); commit talks to a local TCP blackhole,
not the shared broker. This is a boundary failure test, not full broker E2E.
Use --baseline against the unchanged reviewed source to reproduce P2.
"""
import json
import os
import socket
import sys
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition, libversion

from test_active_alerts import IsolatedPostgresTest
from serving import latest_state_consumer as m

BASELINE = "--baseline" in sys.argv
if BASELINE:
    sys.argv.remove("--baseline")


class TestKafkaFailureCadence(IsolatedPostgresTest):
    def test_default_cadence_through_real_blocking_commit_failure(self):
        with self.connect() as conn:
            self.send(conn, station="idle", last_reported=1)
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen()
        server.settimeout(.2)
        stop_server, sockets = threading.Event(), []

        def blackhole():
            while not stop_server.is_set():
                try:
                    client, _ = server.accept()
                    sockets.append(client)
                except socket.timeout:
                    pass

        listener = threading.Thread(target=blackhole)
        listener.start()
        kafka = Consumer({"bootstrap.servers": f"127.0.0.1:{server.getsockname()[1]}",
                          "group.id": "pr46-blackhole", "enable.auto.commit": False,
                          "enable.auto.offset.store": False, "log_level": 0})
        started, sweeps, events = time.monotonic(), [], []
        real_sweep, real_connect = m.refresh_stale_alerts, psycopg.connect

        class KafkaBoundary:
            def subscribe(self, topics):
                kafka.assign([TopicPartition("pr46-blackhole", 0, 0)])

            def poll(self, timeout):
                time.sleep(timeout)
                if time.monotonic() - started < 29:
                    return None
                now = self_test.start
                payload = dict(station_id="delivery", poll_id="p", num_bikes_available=2,
                               num_docks_available=10, is_installed=True, is_renting=True,
                               is_returning=True, last_updated=int(now.timestamp()),
                               last_reported=int(now.timestamp()), collected_at=now.isoformat())
                return SimpleNamespace(value=lambda: json.dumps(payload).encode(), error=lambda: None)

            def commit(self, **kwargs):
                self_test.assertFalse(kwargs["asynchronous"])
                with real_connect(self_test.dsn) as reader:
                    self_test.assertEqual(reader.execute("SELECT num_bikes_available FROM station_status_latest WHERE station_id='delivery'").fetchone(), (2,))
                    self_test.assertEqual(reader.execute("SELECT alert_type FROM active_alerts WHERE station_id='delivery'").fetchone(), ("LOW_BIKES",))
                events.append(("commit_start", round(time.monotonic() - started, 3)))
                try:
                    return kafka.commit(offsets=[TopicPartition("pr46-blackhole", 0, 1)], asynchronous=False)
                finally:
                    events.append(("commit_end", round(time.monotonic() - started, 3)))

            def close(self):
                kafka.close()
                events.append(("kafka_closed", round(time.monotonic() - started, 3)))

        def sweep(conn, threshold):
            real_sweep(conn, threshold)
            sweeps.append(round(time.monotonic() - started, 3))
            print("SWEEP", sweeps[-1], flush=True)

        self_test = self
        try:
            with patch.dict(os.environ, {"GBFS_STATUS_TOPIC": "pr46-blackhole", "KAFKA_BOOTSTRAP_SERVERS": os.getenv("ACTIVE_ALERTS_TEST_KAFKA", "127.0.0.1:1"), "KAFKA_GROUP_ID": "isolated"}), \
                 patch.object(m, "Consumer", return_value=KafkaBoundary()), \
                 patch.object(m.psycopg, "connect", side_effect=lambda *a, **kw: real_connect(self.dsn, **kw)), \
                 patch.object(m, "refresh_stale_alerts", side_effect=sweep):
                with self.assertRaises(KafkaException):
                    m.main()
            duration = events[1][1] - events[0][1]
            print("RUNTIME", sys.version.split()[0], "librdkafka", libversion(), flush=True)
            print("TIMING", "baseline" if BASELINE else "fixed", "sweeps", sweeps, "events", events, "commit_duration", round(duration, 3), flush=True)
            self.assertGreater(duration, 40)
            self.assertLess(duration, 60)
            if BASELINE:
                self.assertEqual(len(sweeps), 1)
            else:
                self.assertGreaterEqual(len(sweeps), 3)
                self.assertTrue(all(29 <= b - a <= 32 for a, b in zip(sweeps, sweeps[1:])), sweeps)
                self.assertTrue(any(events[0][1] < at < events[1][1] for at in sweeps))
            self.assertFalse(any(t.name == "stale-sweep" for t in threading.enumerate()))
            with self.connect() as conn:
                self.assertEqual(conn.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='citibike-stale-sweep'").fetchone()[0], 0)
        finally:
            stop_server.set()
            listener.join(2)
            server.close()
            for client in sockets:
                client.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
