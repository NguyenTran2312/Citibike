"""View station_live, migration, dashboard queries and the station_information consumer.

Same isolated PostgreSQL/Kafka as test_active_alerts.py (never the dev stack);
each test creates and drops its own database.
"""
import json
import os
import signal
import subprocess
import sys
import time
import unittest
from datetime import timedelta
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg.conninfo import conninfo_to_dict

from serving import latest_state_consumer
from test_active_alerts import ROOT, IsolatedPostgresTest

LIVE_MAP = (ROOT / "infra/postgres/live_map.sql").read_text(encoding="utf-8")
# View as first published in PR #49 (2070d50); STALE came only from active_alerts.
LIVE_MAP_V1 = (ROOT / "tests/integration/live_map_v1.sql").read_text(encoding="utf-8")
DASHBOARD = json.loads(
    (ROOT / "infra/grafana/dashboards/citibike-live.json").read_text(encoding="utf-8"))

NORMAL, LOW_BIKES, EMPTY, UNAVAILABLE, STALE, TIME_ERROR = range(6)


class StationLiveTest(IsolatedPostgresTest):
    live_map = LIVE_MAP

    def setUp(self):
        super().setUp()
        self.conn = self.connect(autocommit=True)
        self.addCleanup(self.conn.close)
        self.conn.execute(self.live_map)

    def station(self, station, reported="now()", bikes=5, mapped=True, **flags):
        """Real consumer write, then last_reported set to a PostgreSQL expression."""
        self.send(self.conn, bikes=bikes, station=station, **flags)
        self.conn.execute("UPDATE station_status_latest SET last_reported=" + reported
                          + " WHERE station_id=%s", (station,))
        if mapped:
            self.conn.execute(
                "INSERT INTO station_information_latest VALUES (%s,'p',%s,40.7,-73.9,20,now(),now())",
                (station, "Station " + station))

    def live(self, connection=None):
        rows = (connection or self.conn).execute(
            "SELECT station_id, severity, is_stale, alert_list FROM station_live").fetchall()
        self.assertEqual(len(rows), len({row[0] for row in rows}))
        return {row[0]: row[1:] for row in rows}

    def panel(self, panel_id, tram="__all__", tt="__all__"):
        query = next(p for p in DASHBOARD["panels"] if p["id"] == panel_id)["targets"][0]["rawSql"]
        query = query.replace("${tram:sqlstring}", f"'{tram}'").replace("${tt:sqlstring}", f"'{tt}'")
        self.assertNotIn("${", query)
        return self.conn.execute(query).fetchall()


class TestStaleness(StationLiveTest):
    def test_stopped_consumer_leaves_no_station_normal(self):
        # The defect: rows written while healthy, then nobody sweeps active_alerts.
        self.station("old", "now() - interval '301 seconds'")
        self.station("old-empty", "now() - interval '1 day'", bikes=0)
        self.assertEqual([r[1] for r in self.rows()], ["EMPTY"])
        self.assertEqual(self.live(), {
            "old": (STALE, True, "STALE"),
            "old-empty": (STALE, True, "EMPTY, STALE"),
        })

    def test_threshold_boundary_is_strict(self):
        self.station("s")
        with self.connect() as conn:   # one transaction: now() does not move
            for age, expected in [("300 seconds", (NORMAL, False, None)),
                                  ("300.000001 seconds", (STALE, True, "STALE"))]:
                conn.execute("UPDATE station_status_latest SET last_reported = now() - %s::interval", (age,))
                self.assertEqual(self.live(conn)["s"], expected, age)

    def test_leftover_stale_row_does_not_hide_fresh_data(self):
        self.station("fresh")
        self.station("fresh-low", bikes=1)
        self.conn.execute("INSERT INTO active_alerts SELECT station_id,'STALE',now(),now() FROM station_status_latest")
        self.assertEqual(self.live(), {
            "fresh": (NORMAL, False, None),
            "fresh-low": (LOW_BIKES, False, "LOW_BIKES"),
        })

    def test_null_and_future_reports_are_never_shown_as_fresh(self):
        self.station("null", "NULL")
        self.station("future", "now() + interval '1 day'", bikes=0)
        self.assertEqual(self.live(), {
            "null": (TIME_ERROR, False, None),
            "future": (TIME_ERROR, False, "EMPTY"),
        })

    def test_view_and_sweep_agree_with_default_threshold(self):
        for station, age in [("a", 0), ("b", 200), ("c", 290), ("d", 310), ("e", 9999)]:
            self.station(station, f"now() - interval '{age} seconds'")
        latest_state_consumer.refresh_stale_alerts(self.conn, 300)
        swept = {row[0] for row in self.rows() if row[1] == "STALE"}
        self.assertEqual(swept, {"d", "e"})
        self.assertEqual({s for s, row in self.live().items() if row[1]}, swept)

    def test_severity_priority_and_alert_list(self):
        old = "now() - interval '10 minutes'"
        self.station("normal")
        self.station("low", bikes=2)
        self.station("empty", bikes=0)
        self.station("low-unavailable", bikes=1, is_returning=False)
        self.station("empty-unavailable", bikes=0, is_installed=False)
        self.station("everything", old, bikes=1, is_renting=False)
        self.station("unmapped", mapped=False)
        self.assertEqual(self.live(), {
            "normal": (NORMAL, False, None),
            "low": (LOW_BIKES, False, "LOW_BIKES"),
            "empty": (EMPTY, False, "EMPTY"),
            "low-unavailable": (UNAVAILABLE, False, "LOW_BIKES, UNAVAILABLE"),
            "empty-unavailable": (UNAVAILABLE, False, "EMPTY, UNAVAILABLE"),
            "everything": (STALE, True, "LOW_BIKES, STALE, UNAVAILABLE"),
            "unmapped": (NORMAL, False, None),
        })


class TestMigration(StationLiveTest):
    live_map = LIVE_MAP_V1

    def test_upgrade_from_first_version_twice_keeps_data_and_fixes_staleness(self):
        self.station("old", "now() - interval '1 hour'")
        # Documents the original defect, and that this fixture reproduces it.
        self.assertEqual(self.live(), {"old": (NORMAL, False, None)})
        columns = """SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
                     WHERE attrelid='station_live'::regclass AND attnum>0 ORDER BY attnum"""
        before = self.conn.execute(columns).fetchall()
        information = self.conn.execute("SELECT * FROM station_information_latest").fetchall()
        for _ in range(2):
            self.conn.execute(LIVE_MAP)
            self.assertEqual(self.live(), {"old": (STALE, True, "STALE")})
        self.assertEqual(self.conn.execute(columns).fetchall(), before)
        self.assertEqual(
            self.conn.execute("SELECT * FROM station_information_latest").fetchall(), information)


class TestDashboardQueries(StationLiveTest):
    def setUp(self):
        super().setUp()
        self.station("a", bikes=7)
        self.station("b", bikes=0)
        self.station("c", bikes=2)
        self.station("old", "now() - interval '1 hour'", bikes=9)
        self.station("d", mapped=False)

    def kpis(self, **filters):
        return [self.panel(i, **filters)[0][0] for i in range(1, 6)]

    def test_kpis_match_the_distribution_and_exclude_stale_stations(self):
        self.assertEqual(self.kpis(), [4, 9, 30, 1, 1])
        self.assertEqual(self.panel(8), [(1, 1, 1, 0, 1, 0)])
        self.assertEqual(self.panel(10), [("Station a", 7), ("Station c", 2)])
        self.assertEqual({row[0] for row in self.panel(11)}, {"Station a", "Station b", "Station c"})
        self.assertEqual(len(self.panel(7)), 4)
        self.assertEqual(len(self.panel(9)), 5)

    def test_filters(self):
        self.assertEqual(self.kpis(tram="b"), [1, 0, 10, 1, 0])
        self.assertEqual([row[0] for row in self.panel(9, tt="4")], ["Station old"])
        self.assertEqual(self.panel(9, tram="a", tt="4"), [])
        for variable in DASHBOARD["templating"]["list"]:
            values = [row[1] for row in self.conn.execute(variable["query"]).fetchall()]
            expected = (["a", "b", "c", "d", "old"] if variable["name"] == "tram"
                        else ["0", "1", "2", "3", "4", "5"])
            self.assertEqual(sorted(values), sorted(["__all__"] + expected))

    def test_stopped_pipeline_shows_no_live_numbers(self):
        self.conn.execute("UPDATE station_status_latest SET last_reported = now() - interval '6 minutes'")
        self.assertEqual(self.kpis(), [4, None, None, None, 4])
        self.assertEqual(self.panel(8), [(0, 0, 0, 0, 4, 0)])
        self.assertEqual(self.panel(10) + self.panel(11), [])

    def test_timestamps_have_date_and_new_york_time(self):
        self.conn.execute("""UPDATE station_status_latest SET
            collected_at='2026-07-02T03:04:05Z', last_reported='2026-01-02T03:04:05Z'""")
        self.assertEqual(self.panel(6), [("01/07/2026 23:04:05",)])      # EDT
        self.assertEqual(self.panel(7)[0][7], "01/01/2026 22:04:05")     # EST
        self.assertEqual(self.panel(9)[0][-1], "01/01/2026 22:04:05")


class TestInformationConsumer(StationLiveTest):
    """The real process against real Kafka and PostgreSQL."""

    def setUp(self):
        super().setUp()
        self.bootstrap = os.environ["ACTIVE_ALERTS_TEST_KAFKA"]
        suffix = uuid4().hex
        self.topic, self.invalid, self.group = (f"pr49-{kind}-{suffix}" for kind in ("info", "invalid", "group"))
        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        topics = [self.topic, self.invalid]
        for future in admin.create_topics([NewTopic(t, 1, 1) for t in topics]).values():
            future.result(20)
        self.addCleanup(lambda: [f.result(20) for f in admin.delete_topics(topics).values()])

    def message(self, station="s", second=0, **changes):
        now = self.start + timedelta(seconds=second)
        return json.dumps({"station_id": station, "poll_id": f"p{second}", "name": f"name {second}",
                           "lat": 40.7, "lon": -73.9, "capacity": 20,
                           "last_updated": int(now.timestamp()),
                           "collected_at": now.isoformat(), **changes}).encode()

    def produce(self, *values):
        producer, errors = Producer({"bootstrap.servers": self.bootstrap}), []
        for value in values:
            producer.produce(self.topic, value=value, on_delivery=lambda err, _: errors.append(err))
        self.assertEqual(producer.flush(20), 0)
        self.assertEqual(errors, [None] * len(values))

    def start_consumer(self):
        pg = conninfo_to_dict(self.dsn)
        env = {**os.environ, "PYTHONPATH": str(ROOT),
               "KAFKA_BOOTSTRAP_SERVERS": self.bootstrap, "KAFKA_GROUP_ID": self.group,
               "GBFS_INFORMATION_TOPIC": self.topic, "GBFS_INVALID_TOPIC": self.invalid,
               "PGHOST": pg["host"], "PGPORT": str(pg["port"]), "PGUSER": pg["user"],
               "PGPASSWORD": pg["password"], "PGDATABASE": self.database}
        process = subprocess.Popen(
            [sys.executable, "-m", "serving.station_information_consumer"], cwd=ROOT, env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate()

        self.addCleanup(cleanup)
        return process

    def committed(self):
        reader = Consumer({"bootstrap.servers": self.bootstrap, "group.id": self.group})
        try:
            return reader.committed([TopicPartition(self.topic, 0)], timeout=10)[0].offset
        except KafkaException:      # group coordinator not ready yet
            return None
        finally:
            reader.close()

    def wait_committed(self, offset, process):
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            if process.poll() is not None:
                self.fail(f"consumer exited {process.returncode}: {process.stderr.read()}")
            if self.committed() == offset:
                return
            time.sleep(.3)
        self.fail(f"offset {offset} never committed, last seen {self.committed()}")

    def stop(self, process):
        process.send_signal(signal.SIGTERM)
        _, error = process.communicate(timeout=30)
        self.assertEqual(process.returncode, 0, error)

    def information(self):
        return self.conn.execute(
            "SELECT station_id, poll_id, name, capacity FROM station_information_latest ORDER BY 1").fetchall()

    def quarantined(self, count):
        reader = Consumer({"bootstrap.servers": self.bootstrap, "group.id": uuid4().hex,
                           "auto.offset.reset": "earliest", "enable.auto.commit": False})
        try:
            reader.subscribe([self.invalid])
            found, deadline = [], time.monotonic() + 20
            while len(found) < count and time.monotonic() < deadline:
                message = reader.poll(1)
                if message is not None and message.error() is None:
                    found.append((json.loads(message.value())["error_type"],
                                  dict(message.headers())["source_offset"]))
            return found
        finally:
            reader.close()

    def test_latest_wins_bad_messages_are_quarantined_and_restart_continues(self):
        self.produce(
            self.message(second=10),
            self.message(second=5),                          # older poll
            self.message(second=10, name="same poll time"),  # replay with equal collected_at
            b"not json",
            self.message("nul", name="a\x00b"),              # valid JSON, PostgreSQL refuses NUL
            self.message("last", capacity=None),
        )
        process = self.start_consumer()
        self.wait_committed(6, process)
        self.stop(process)
        self.assertEqual(self.information(), [("last", "p0", "name 0", None), ("s", "p10", "name 10", 20)])
        self.assertEqual(self.quarantined(2), [("CONSUMER_VALIDATION_ERROR", b"3"), ("DATABASE_REJECTED", b"4")])

        self.produce(self.message(second=20))
        process = self.start_consumer()
        self.wait_committed(7, process)
        self.stop(process)
        self.assertIn(("s", "p20", "name 20", 20), self.information())

    def test_missing_table_stops_the_consumer_and_loses_nothing(self):
        """Old volume where live_map.sql was not run yet."""
        self.produce(self.message())
        self.conn.execute("DROP VIEW station_live; DROP TABLE station_information_latest")
        process = self.start_consumer()
        _, error = process.communicate(timeout=30)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("station_information_latest", error)
        self.conn.execute(LIVE_MAP)
        process = self.start_consumer()
        self.wait_committed(1, process)
        self.stop(process)
        self.assertEqual(self.information(), [("s", "p0", "name 0", 20)])


if __name__ == "__main__":
    unittest.main()
