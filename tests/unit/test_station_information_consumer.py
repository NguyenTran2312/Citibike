"""station_information consumer: UPSERT, quarantine và thứ tự commit offset."""
import json
import os
import signal
import unittest
from unittest.mock import MagicMock, Mock, patch

import psycopg

from serving import station_information_consumer as m

VALID_INFORMATION = {
    "station_id": "test-station",
    "poll_id": "station_information-test",
    "name": "W 21 St & 6 Ave",
    "lat": 40.7417,
    "lon": -73.9942,
    "capacity": 39,
    "last_updated": 1794891057,
    "collected_at": "2026-11-17T05:00:00Z",
}


class FakeMessage:
    def __init__(self, value, error=None):
        self._value, self._error = value, error

    def value(self):
        return self._value

    def error(self):
        return self._error


def message(**changes):
    return FakeMessage(json.dumps({**VALID_INFORMATION, **changes}).encode())


def make_connection():
    connection = MagicMock()
    # Không nuốt exception khi thoát khối transaction, như psycopg thật.
    connection.transaction.return_value.__exit__.return_value = False
    return connection


class TestProcessInformation(unittest.TestCase):
    def setUp(self):
        self.connection = make_connection()
        self.quarantine = Mock()

    def process(self, msg):
        m.process_information(msg, self.connection, self.quarantine)

    def test_valid_message_is_upserted(self):
        self.process(message())
        query, values = self.connection.execute.call_args.args
        self.assertEqual(query, m.UPSERT)
        self.assertEqual(values[:7], ("test-station", "station_information-test",
                                      "W 21 St & 6 Ave", 40.7417, -73.9942, 39, 1794891057))
        self.quarantine.send.assert_not_called()

    def test_invalid_messages_are_quarantined_without_touching_postgres(self):
        for msg in (message(lat=91), message(name=""), message(capacity=-1),
                    FakeMessage(b"{"), FakeMessage(b"\xff"), FakeMessage(None)):
            with self.subTest(value=msg.value()):
                self.quarantine.reset_mock()
                self.process(msg)
                self.connection.execute.assert_not_called()
                sent, error_type, _ = self.quarantine.send.call_args.args
                self.assertIs(sent, msg)
                self.assertEqual(error_type, "CONSUMER_VALIDATION_ERROR")

    def test_row_rejected_by_database_is_quarantined(self):
        self.connection.execute.side_effect = psycopg.DataError("NUL")
        self.process(message())
        self.assertEqual(self.quarantine.send.call_args.args[1], "DATABASE_REJECTED")

    def test_lost_connection_is_not_quarantined(self):
        self.connection.execute.side_effect = psycopg.OperationalError("gone")
        with self.assertRaises(psycopg.OperationalError):
            self.process(message())
        self.quarantine.send.assert_not_called()


class TestMain(unittest.TestCase):
    ENV = {"KAFKA_BOOTSTRAP_SERVERS": "kafka:1", "GBFS_INFORMATION_TOPIC": "info",
           "GBFS_INVALID_TOPIC": "invalid", "KAFKA_GROUP_ID": "group"}

    def run_main(self, polls, connection=None, commit=None):
        """Chạy main() với Kafka/PostgreSQL giả; poll hết danh sách thì gửi SIGTERM."""
        self.events = []
        self.connection = connection or make_connection()
        self.connection.transaction.return_value.__exit__.side_effect = (
            lambda *_: self.events.append("postgres"))
        self.consumer = Mock()
        polls = iter(polls)

        def poll(_):
            item = next(polls, None)
            if item is None:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return item

        def do_commit(**kwargs):
            self.assertFalse(kwargs["asynchronous"])
            self.events.append("offset")
            return commit or [Mock(error=None)]

        self.consumer.poll.side_effect = poll
        self.consumer.commit.side_effect = do_commit
        self.handlers = {}
        with patch.dict(os.environ, self.ENV), \
             patch.object(m, "Consumer", return_value=self.consumer) as consumer_class, \
             patch.object(m, "Quarantine"), \
             patch.object(m.signal, "signal", side_effect=self.handlers.__setitem__), \
             patch.object(m.psycopg, "connect") as connect:
            connect.return_value.__enter__.return_value = self.connection
            connect.return_value.__exit__.return_value = False
            try:
                m.main()
            finally:
                self.config = consumer_class.call_args.args[0]

    def test_offset_is_committed_after_postgres_and_sigterm_stops(self):
        self.run_main([message(), message(station_id="second")])
        self.assertEqual(self.events, ["postgres", "offset"] * 2)
        self.consumer.close.assert_called_once_with()
        self.assertIs(self.config["enable.auto.commit"], False)
        self.assertEqual(self.config["auto.offset.reset"], "earliest")

    def test_failures_stop_the_consumer_without_committing(self):
        connection = make_connection()
        # Lần execute đầu là kiểm tra bảng lúc khởi động.
        connection.execute.side_effect = [None, psycopg.OperationalError("gone")]
        cases = [
            ("postgres", psycopg.OperationalError, [message()], connection),
            ("kafka", RuntimeError, [FakeMessage(None, error="broker down")], None),
        ]
        for name, error, polls, conn in cases:
            with self.subTest(name):
                with self.assertRaises(error):
                    self.run_main(polls, connection=conn)
                self.assertNotIn("offset", self.events)
                self.consumer.close.assert_called_once_with()

    def test_offset_commit_error_stops_the_consumer(self):
        with self.assertRaisesRegex(RuntimeError, "rejected"):
            self.run_main([message()], commit=[Mock(error="rejected")])


if __name__ == "__main__":
    unittest.main()
