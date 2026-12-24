"""Requires explicitly isolated PG/Kafka endpoints; never runs on the dev stack.

Each test creates/drops its own database. Run through active-alerts CI job or
set ACTIVE_ALERTS_TEST_DSN and ACTIVE_ALERTS_TEST_KAFKA on isolated infrastructure.
"""
import json
import os
from pathlib import Path
import runpy
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from confluent_kafka import Consumer, Producer, TopicPartition

from serving import latest_state_consumer as m

ROOT = Path(__file__).resolve().parents[2]


class IsolatedPostgresTest(unittest.TestCase):
    def setUp(self):
        admin = os.environ["ACTIVE_ALERTS_TEST_DSN"]
        if os.environ.get("ACTIVE_ALERTS_TEST_ISOLATED") != "1":
            raise RuntimeError("Explicit isolated infrastructure acknowledgement required")
        self.database = "pr46_test_" + uuid4().hex
        self.admin = psycopg.connect(admin, autocommit=True)
        self.admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(self.database)))
        self.dsn = make_conninfo(admin, dbname=self.database)
        self.addCleanup(self.cleanup_database)
        with self.connect() as conn:
            conn.execute((ROOT / "infra/postgres/init.sql").read_text())
        self.start = datetime.now(timezone.utc).replace(microsecond=0)

    def cleanup_database(self):
        self.admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(self.database)))
        self.admin.close()

    def connect(self, **kwargs):
        return psycopg.connect(self.dsn, **kwargs)

    def send(self, conn, bikes=3, second=0, station="s", **extra):
        now = self.start + timedelta(seconds=second)
        payload = dict(station_id=station, poll_id=f"p{second}", schema_version=1,
                       num_bikes_available=bikes, num_docks_available=10,
                       is_installed=True, is_renting=True, is_returning=True,
                       last_updated=int(now.timestamp()), last_reported=int(now.timestamp()),
                       collected_at=now.isoformat())
        payload.update(extra)
        quarantine = Mock()
        result = m.process_message(SimpleNamespace(value=lambda: json.dumps(payload).encode()), conn, quarantine)
        self.assertEqual(result, "upserted")
        quarantine.send.assert_not_called()

    def rows(self):
        with self.connect() as conn:
            return conn.execute("SELECT * FROM active_alerts ORDER BY station_id,alert_type").fetchall()

    def sweep(self):
        with self.connect(autocommit=True) as conn:
            m.refresh_stale_alerts(conn, 180)


class TestActiveAlerts(IsolatedPostgresTest):
    def test_existing_author_acceptance(self):
        real_connect = psycopg.connect
        with patch.object(m.psycopg, "connect", side_effect=lambda *a, **kw: real_connect(self.dsn, **kw)):
            runpy.run_path(str(ROOT / "tests/integration/check_stock_alerts.py"))

    def test_committed_replay_equal_old_and_opened_at(self):
        with self.connect() as conn:
            self.send(conn, bikes=2)
        original = self.rows()
        for bikes, second in [(2, 0), (0, -1), (0, 0)]:
            with self.connect() as conn:
                self.send(conn, bikes=bikes, second=second)
            self.assertEqual(self.rows(), original)
        with self.connect() as conn:
            self.send(conn, bikes=1, second=1)
        after = self.rows()
        self.assertEqual(after[0][2], original[0][2])
        self.assertGreater(after[0][3], original[0][3])

    def test_stale_boundary_null_future_and_opened_at(self):
        with self.connect() as conn:
            self.send(conn)
            conn.execute("UPDATE station_status_latest SET last_reported=now()-interval '180 seconds'")
            m.refresh_stale_alerts(conn, 180)
            self.assertEqual(conn.execute("SELECT * FROM active_alerts").fetchall(), [])
            conn.execute("UPDATE station_status_latest SET last_reported=now()-interval '180.000001 seconds'")
            m.refresh_stale_alerts(conn, 180)
        opened = self.rows()[0][2]
        self.sweep()
        self.assertEqual(self.rows()[0][2], opened)
        for expression in ["NULL", "now()+interval '1 day'"]:
            with self.connect() as conn:
                conn.execute("UPDATE station_status_latest SET last_reported=" + expression)
            self.sweep()
            self.assertEqual(self.rows(), [])

    def test_stock_transaction_rolls_back_status_and_all_alerts(self):
        with self.connect() as conn:
            self.send(conn, bikes=2)
            conn.execute("""CREATE FUNCTION fail_alert() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='23514'; END $$""")
            conn.execute("CREATE TRIGGER fail_alert BEFORE INSERT ON active_alerts FOR EACH ROW EXECUTE FUNCTION fail_alert()")
        before = self.rows()
        with self.connect() as conn:
            with self.assertRaises(psycopg.IntegrityError):
                self.send(conn, bikes=0, second=1)
        self.assertEqual(self.rows(), before)
        with self.connect() as conn:
            self.assertEqual(conn.execute("SELECT num_bikes_available FROM station_status_latest").fetchone()[0], 2)

    def test_sweep_rollback_is_atomic(self):
        with self.connect() as conn:
            self.send(conn, station="fresh")
            self.send(conn, station="old", last_reported=1)
            conn.execute("INSERT INTO active_alerts VALUES ('fresh','STALE',now(),now())")
            conn.execute("""CREATE FUNCTION fail_alert() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='23514'; END $$""")
            conn.execute("CREATE TRIGGER fail_alert BEFORE INSERT ON active_alerts FOR EACH ROW EXECUTE FUNCTION fail_alert()")
        before = self.rows()
        with self.assertRaises(psycopg.IntegrityError):
            self.sweep()
        self.assertEqual(self.rows(), before)
        with self.connect() as conn:
            conn.execute("DROP TRIGGER fail_alert ON active_alerts")
        self.sweep()
        self.assertEqual([(r[0], r[1]) for r in self.rows()], [("old", "STALE")])

    def wait_for_lock(self, pid):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with self.connect() as reader:
                event = reader.execute("SELECT wait_event_type FROM pg_stat_activity WHERE pid=%s", (pid,)).fetchone()
            if event and event[0] == "Lock":
                return
            time.sleep(.01)
        self.fail("Expected transaction never blocked on row lock")

    def test_waiting_sweep_rechecks_updated_row_after_writer_commit(self):
        with self.connect() as conn:
            self.send(conn, last_reported=1)
        errors = []
        with self.connect() as writer, self.connect(autocommit=True) as sweeper:
            writer.execute("SELECT station_id FROM station_status_latest FOR NO KEY UPDATE")
            self.send(writer, second=1)  # uncommitted fresh row owns the station lock

            def sweep():
                try:
                    m.refresh_stale_alerts(sweeper, 180)
                except BaseException as error:
                    errors.append(error)

            thread = threading.Thread(target=sweep)
            thread.start()
            try:
                self.wait_for_lock(sweeper.info.backend_pid)
            finally:
                writer.commit()
                thread.join(5)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(self.rows(), [])  # old snapshot must not reopen STALE

    def test_writer_waits_for_sweep_and_next_sweep_closes_stale(self):
        with self.connect() as conn:
            self.send(conn, last_reported=1)
        errors = []
        with self.connect() as sweeper, self.connect() as writer:
            # Hold the real sweep's transaction open to deterministically order it first.
            with sweeper.transaction():
                m.refresh_stale_alerts(sweeper, 180)

                def update():
                    try:
                        self.send(writer, bikes=2, second=1)
                        writer.commit()
                    except BaseException as error:
                        errors.append(error)

                thread = threading.Thread(target=update)
                thread.start()
                self.wait_for_lock(writer.info.backend_pid)
            thread.join(5)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.sweep()
        self.assertEqual([r[1] for r in self.rows()], ["LOW_BIKES"])

    def test_idle_worker_opens_and_fresh_update_closes_stale(self):
        with self.connect() as conn:
            self.send(conn, last_reported=1)
        real_connect = psycopg.connect
        with patch.object(m, "STALE_SCAN_INTERVAL_SECONDS", .05), \
             patch.object(m.psycopg, "connect", side_effect=lambda *args, **kw: real_connect(self.dsn, **kw)):
            worker = m.StaleSweepWorker(180)
            worker.start()
            try:
                deadline = time.monotonic() + 5
                while not self.rows() and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertEqual([r[1] for r in self.rows()], ["STALE"])
                with self.connect() as conn:
                    self.send(conn, second=1)
                deadline = time.monotonic() + 5
                while self.rows() and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertEqual(self.rows(), [])
            finally:
                worker.stop()
            worker.check()
        with self.connect() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='citibike-stale-sweep'").fetchone()[0], 0)

    def test_real_kafka_offset_after_pg_commit(self):
        bootstrap = os.environ["ACTIVE_ALERTS_TEST_KAFKA"]
        topic, group = "pr46-" + uuid4().hex, "pr46-" + uuid4().hex
        now = self.start
        payload = dict(station_id="kafka", poll_id="p", num_bikes_available=2,
                       num_docks_available=10, is_installed=True, is_renting=True,
                       is_returning=True, last_updated=int(now.timestamp()),
                       last_reported=int(now.timestamp()), collected_at=now.isoformat())
        producer = Producer({"bootstrap.servers": bootstrap})
        delivered = []
        producer.produce(topic, value=json.dumps(payload).encode(), on_delivery=lambda err, msg: delivered.append(err))
        self.assertEqual(producer.flush(15), 0)
        self.assertEqual(delivered, [None])
        consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                             "auto.offset.reset": "earliest", "enable.auto.commit": False,
                             "enable.auto.offset.store": False})
        try:
            consumer.subscribe([topic])
            deadline, message = time.monotonic() + 20, None
            while message is None and time.monotonic() < deadline:
                message = consumer.poll(1)
            self.assertIsNotNone(message)
            self.assertIsNone(message.error())
            with self.connect() as conn:
                m.process_message(message, conn, Mock())
            # Independent reader proves visibility before the real sync offset commit.
            self.assertEqual([r[1] for r in self.rows()], ["LOW_BIKES"])
            result = consumer.commit(message=message, asynchronous=False)
            self.assertTrue(result)
            self.assertTrue(all(offset.error is None for offset in result))
            committed = consumer.committed([TopicPartition(topic, message.partition())], timeout=10)
            self.assertEqual(committed[0].offset, message.offset() + 1)
        finally:
            consumer.close()

    def test_worker_recovers_after_real_sql_failure(self):
        with self.connect() as conn:
            self.send(conn, last_reported=1)
            conn.execute("""CREATE FUNCTION fail_alert() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='23514'; END $$""")
            conn.execute("CREATE TRIGGER fail_alert BEFORE INSERT ON active_alerts FOR EACH ROW EXECUTE FUNCTION fail_alert()")
        real_connect, real_refresh, failed = psycopg.connect, m.refresh_stale_alerts, threading.Event()
        connections = []

        def connect(*args, **kwargs):
            conn = real_connect(self.dsn, **kwargs)
            if kwargs.get("application_name") == "citibike-stale-sweep":
                connections.append(conn)
            return conn

        def refresh(conn, threshold):
            try:
                return real_refresh(conn, threshold)
            except psycopg.Error:
                failed.set()
                raise

        with patch.object(m, "STALE_RETRY_SECONDS", .05), \
             patch.object(m.psycopg, "connect", side_effect=connect), \
             patch.object(m, "refresh_stale_alerts", side_effect=refresh), \
             self.assertLogs(m.logger, level="ERROR"):
            worker = m.StaleSweepWorker(180)
            worker.start()
            try:
                self.assertTrue(failed.wait(5))
                self.assertEqual(self.rows(), [])
                with self.connect() as conn:
                    conn.execute("DROP TRIGGER fail_alert ON active_alerts")
                deadline = time.monotonic() + 5
                while not self.rows() and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertEqual([r[1] for r in self.rows()], ["STALE"])
                worker.check()
            finally:
                worker.stop()
        self.assertGreaterEqual(len(connections), 2)
        self.assertTrue(all(conn.closed for conn in connections))


if __name__ == "__main__":
    unittest.main()
