"""Thread/lifecycle tests use real scheduling, with only external I/O doubled."""
import os
import signal
import threading
import time
import unittest
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import psycopg

from serving import latest_state_consumer as m


class TestStaleWorker(unittest.TestCase):
    def test_cadence_and_owned_connection(self):
        scans = []
        ready = threading.Event()
        connection = MagicMock()

        def sweep(conn, threshold):
            self.assertIs(conn, connection)
            self.assertEqual(threshold, 180)
            scans.append((time.monotonic(), threading.get_ident()))
            if len(scans) >= 3:
                ready.set()

        with patch.object(m, "STALE_SCAN_INTERVAL_SECONDS", .04), \
             patch.object(m.psycopg, "connect", return_value=connection) as connect, \
             patch.object(m, "refresh_stale_alerts", side_effect=sweep):
            worker = m.StaleSweepWorker(180)
            worker.start()
            try:
                self.assertTrue(ready.wait(2), scans)
                worker.check()
            finally:
                worker.stop()
            self.assertFalse(worker._thread.is_alive())
            self.assertTrue(all(tid != threading.get_ident() for _, tid in scans))
            self.assertTrue(all(.02 <= b[0] - a[0] < .5 for a, b in zip(scans, scans[1:])))
            self.assertEqual(connect.call_count, 1)
            connection.close.assert_called_once()

    def test_failed_sweep_rolls_back_closes_and_reconnects(self):
        recovered = threading.Event()
        first, second = MagicMock(), MagicMock()

        def sweep(conn, threshold):
            if conn is first:
                raise psycopg.OperationalError("lost connection")
            recovered.set()

        with patch.object(m, "STALE_RETRY_SECONDS", .01), \
             patch.object(m.psycopg, "connect", side_effect=[first, second]), \
             patch.object(m, "refresh_stale_alerts", side_effect=sweep), \
             self.assertLogs(m.logger, level="ERROR"):
            worker = m.StaleSweepWorker(180)
            worker.start()
            try:
                self.assertTrue(recovered.wait(2))
                worker.check()
            finally:
                worker.stop()
        first.rollback.assert_called_once()
        first.close.assert_called_once()
        second.close.assert_called_once()

    def test_unexpected_worker_exit_is_logged_and_propagated(self):
        with patch.object(m.psycopg, "connect", side_effect=SystemExit("fatal")), \
             self.assertLogs(m.logger, level="CRITICAL"):
            worker = m.StaleSweepWorker(180)
            worker.start()
            worker._thread.join(2)
            try:
                with self.assertRaisesRegex(RuntimeError, "STALE"):
                    worker.check()
            finally:
                worker.stop()

    def test_final_connection_close_failure_is_observable(self):
        ready = threading.Event()
        connection = MagicMock()
        connection.close.side_effect = RuntimeError("close failed")
        with patch.object(m.psycopg, "connect", return_value=connection), \
             patch.object(m, "refresh_stale_alerts", side_effect=lambda *args: ready.set()), \
             self.assertLogs(m.logger, level="CRITICAL"):
            worker = m.StaleSweepWorker(180)
            worker.start()
            self.assertTrue(ready.wait(2))
            worker.stop()
            with self.assertRaisesRegex(RuntimeError, "STALE"):
                worker.check()

    def test_connection_open_failure_retries_and_recovers(self):
        ready = threading.Event()
        connection = MagicMock()
        with patch.object(m, "STALE_RETRY_SECONDS", .01), \
             patch.object(m.psycopg, "connect", side_effect=[psycopg.OperationalError("connect failed"), connection]), \
             patch.object(m, "refresh_stale_alerts", side_effect=lambda *args: ready.set()), \
             self.assertLogs(m.logger, level="ERROR"):
            worker = m.StaleSweepWorker(180)
            worker.start()
            try:
                self.assertTrue(ready.wait(2))
                worker.check()
            finally:
                worker.stop()


class TestConsumerLifecycle(unittest.TestCase):
    def run_service(self, failure=False):
        handlers, order, scans = {}, [], []
        commit_started = threading.Event()
        swept_during_commit = threading.Event()
        swept_during_close = threading.Event()
        closing = threading.Event()
        main_connection, sweep_connection = MagicMock(), MagicMock()
        main_connection.__enter__.return_value = main_connection

        @contextmanager
        def transaction():
            order.append("pg_begin")
            yield
            order.append("pg_commit")

        main_connection.transaction.side_effect = transaction
        main_connection.execute.return_value.rowcount = 1

        def sweep(connection, threshold):
            self.assertIs(connection, sweep_connection)
            scans.append(time.monotonic())
            if commit_started.is_set():
                swept_during_commit.set()
            if closing.is_set():
                swept_during_close.set()

        class Kafka:
            delivered = False

            def subscribe(self, topics):
                pass

            def poll(self, timeout):
                if not self.delivered:
                    from test_gbfs_latest_state_consumer import VALID_STATUS
                    import json
                    self.delivered = True
                    return SimpleNamespace(value=lambda: json.dumps(VALID_STATUS).encode(), error=lambda: None)
                handlers[signal.SIGTERM](signal.SIGTERM, None)

            def commit(self, **kwargs):
                order.append("kafka_commit")
                self_test.assertFalse(kwargs["asynchronous"])
                commit_started.set()
                self_test.assertTrue(swept_during_commit.wait(2))
                if failure:
                    raise RuntimeError("commit failed")
                return []

            def close(self):
                closing.set()
                self_test.assertTrue(swept_during_close.wait(2))
                order.append("kafka_closed")

        self_test = self
        with patch.dict(os.environ, {"GBFS_STATUS_TOPIC": "test", "KAFKA_BOOTSTRAP_SERVERS": "unused:9092", "KAFKA_GROUP_ID": "test"}), \
             patch.object(m.signal, "signal", side_effect=lambda s, h: handlers.update({s: h})), \
             patch.object(m, "Consumer", return_value=Kafka()), patch.object(m, "Quarantine"), \
             patch.object(m, "STALE_SCAN_INTERVAL_SECONDS", .02), \
             patch.object(m.psycopg, "connect", side_effect=lambda **kw: main_connection if threading.current_thread() is threading.main_thread() else sweep_connection), \
             patch.object(m, "refresh_stale_alerts", side_effect=sweep):
            if failure:
                with self.assertRaisesRegex(RuntimeError, "commit failed"):
                    m.main()
            else:
                m.main()
        self.assertLess(order.index("pg_commit"), order.index("kafka_commit"))
        self.assertIn("kafka_closed", order)
        sweep_connection.close.assert_called_once()
        self.assertFalse(any(t.name == "stale-sweep" for t in threading.enumerate()))

    def test_commit_block_and_graceful_shutdown(self):
        self.run_service()

    def test_commit_failure_closes_kafka_and_worker_then_propagates(self):
        self.run_service(failure=True)


if __name__ == "__main__":
    unittest.main()
