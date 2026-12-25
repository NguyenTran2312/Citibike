"""MOD-02 (#30): station mapping, its SCD2 snapshot and the Gold tests, on Trino.

Builds the dbt project against throwaway schemas, never `silver` or `gold`.
Needs dbt-trino and a Trino server with an Iceberg catalog (TRINO_HOST,
TRINO_PORT, TRINO_CATALOG). See docs/station_mapping_policy.md for the command.
"""

import json
import os
import subprocess
import tempfile
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import trino

PROJECT = Path(__file__).resolve().parents[2] / "models" / "dbt"
HOST = os.environ.get("TRINO_HOST", "trino")
PORT = int(os.environ.get("TRINO_PORT", "8080"))
CATALOG = os.environ.get("TRINO_CATALOG", "iceberg")

# "cautious" leaves out tests that also need a model outside this selection
# (station_hourly_metrics); the default would run them because they read silver.trips.
MAPPING = ("--select", "+station_id_bridge_current", "+station_mapping_snapshot",
           "--indirect-selection", "cautious")

NOW = datetime.now(timezone.utc).replace(microsecond=0)
DAY = timedelta(days=1)

TRIPS_DDL = """
CREATE TABLE {table} (
    ride_id varchar, start_station_id varchar, end_station_id varchar,
    started_at_local timestamp(6), ended_at_local timestamp(6),
    started_tz_status varchar, ended_tz_status varchar,
    start_date date, start_hour integer, trip_validity varchar)
"""
INFORMATION_DDL = """
CREATE TABLE {table} (
    station_id varchar, poll_id varchar,
    collected_at timestamp(6) with time zone,
    name varchar, short_name varchar, lat double, lon double, capacity integer)
"""

# ride, start id, end id, start, end, start status, end status, validity
TRIPS = [
    ("R1", "5000.1", "7000.01", "2026-03-10 08:05:00", "2026-03-10 08:20:00", "OK", "OK", "OK"),
    ("R2", "5000.10", "8000.01", "2026-03-10 08:30:00", "2026-03-10 09:01:00", "OK", "OK", "OK"),
    ("R3", None, "9999.99", "2026-03-10 08:40:00", "2026-03-10 08:59:00", "OK", "OK", "OK"),
    ("R4", None, "8000.01", "2026-03-10 08:45:00", "2026-03-10 08:58:00", "OK", "OK", "OK"),
    # Ends in the repeated hour: only the START side is countable.
    ("R5", "5000.1", "8000.01", "2026-11-01 00:50:00", "2026-11-01 01:10:00", "OK", "AMBIGUOUS", "UNCERTAIN"),
    ("R6", "5000.1", "6000.01", "2026-03-11 10:00:00", "2026-03-11 09:00:00", "OK", "OK", "ENDED_BEFORE_STARTED"),
]

# GBFS station_id -> short_name
FIRST_POLL = {
    "g1": "5000.1",
    "g2": "6000.01",
    "g3": None,
    "g4": "7000.01",
    "g5": "7000.01",
    "g6": " 8000.01 ",
    "g7": "4000.01",
}
CHANGED_POLL = {**FIRST_POLL, "g1": "5000.2", "g8": "8100.01"}
del CHANGED_POLL["g2"]


def literal(value):
    return "NULL" if value is None else "'{}'".format(value.replace("'", "''"))


class StationMappingTest(unittest.TestCase):
    def setUp(self):
        run = uuid.uuid4().hex[:8]
        self.silver = f"mod02_itest_{run}_silver"
        self.gold = f"mod02_itest_{run}_gold"
        self.connection = trino.dbapi.connect(host=HOST, port=PORT, user="mod02-itest",
                                              catalog=CATALOG)
        self.addCleanup(self.connection.close)
        for schema in (self.silver, self.gold):
            self.sql(f"CREATE SCHEMA {CATALOG}.{schema}")
            self.addCleanup(self.drop_schema, schema)

        self.workdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.workdir.cleanup)
        Path(self.workdir.name, "profiles.yml").write_text(json.dumps({
            "citibike": {"target": "itest", "outputs": {"itest": {
                "type": "trino", "method": "none", "host": HOST, "port": PORT,
                "user": "mod02-itest", "catalog": CATALOG, "schema": self.gold,
                "threads": 4, "http_scheme": "http"}}}}))

        self.sql(TRIPS_DDL.format(table=f"{CATALOG}.{self.silver}.trips"))
        self.sql(INFORMATION_DDL.format(
            table=f"{CATALOG}.{self.silver}.gbfs_station_information"))
        rows = ", ".join(
            "({}, {}, {}, TIMESTAMP '{}', TIMESTAMP '{}', {}, {}, DATE '{}', {}, {})".format(
                literal(ride), literal(start_id), literal(end_id), start, end,
                literal(start_tz), literal(end_tz), start[:10], int(start[11:13]),
                literal(validity))
            for ride, start_id, end_id, start, end, start_tz, end_tz, validity in TRIPS)
        self.sql(f"INSERT INTO {CATALOG}.{self.silver}.trips VALUES {rows}")

    def drop_schema(self, schema):
        for (table,) in self.sql(f"SHOW TABLES FROM {CATALOG}.{schema}"):
            self.sql(f'DROP TABLE {CATALOG}.{schema}."{table}"')
        self.sql(f"DROP SCHEMA {CATALOG}.{schema}")

    def sql(self, statement):
        cursor = self.connection.cursor()
        cursor.execute(statement)
        return cursor.fetchall()

    def add_poll(self, poll_id, stations, collected_at):
        stamp = collected_at.strftime("%Y-%m-%d %H:%M:%S") + " UTC"
        rows = ", ".join(
            f"('{station}', '{poll_id}', TIMESTAMP '{stamp}', 'Station {station}', "
            f"{literal(short_name)}, 40.7, -74.0, 20)"
            for station, short_name in stations.items())
        self.sql(f"INSERT INTO {CATALOG}.{self.silver}.gbfs_station_information VALUES {rows}")

    def dbt(self, *arguments):
        """Run dbt; return (exit code, {node name: status})."""
        target = Path(self.workdir.name, "target")
        result = subprocess.run(
            ["dbt", *arguments, "--project-dir", str(PROJECT),
             "--profiles-dir", self.workdir.name, "--target-path", str(target),
             "--log-path", self.workdir.name, "--no-partial-parse",
             "--vars", json.dumps({"silver_schema": self.silver})],
            capture_output=True, text=True,
            env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})
        self.assertIn(result.returncode, (0, 1), result.stdout + result.stderr)
        self.output = result.stdout + result.stderr
        report = json.loads((target / "run_results.json").read_text())
        return result.returncode, {
            r["unique_id"].split(".")[2]: r["status"] for r in report["results"]}

    def build_mapping(self):
        code, statuses = self.dbt("build", *MAPPING)
        self.assertEqual(code, 0, self.output)
        return statuses

    def bridge(self):
        return {row[0]: tuple(row[1:]) for row in self.sql(
            "SELECT mapping_key, trip_station_id, gbfs_station_id, gbfs_candidate_count, "
            f"mapping_status FROM {CATALOG}.{self.gold}.station_id_bridge_current")}

    def history(self):
        """[(station_id, short_name, opened at, is open)] in time order."""
        return [tuple(row) for row in self.sql(
            "SELECT station_id, short_name, to_unixtime(dbt_valid_from), dbt_valid_to IS NULL "
            f"FROM {CATALOG}.{self.gold}.station_mapping_snapshot "
            "ORDER BY station_id, dbt_valid_from")]

    def test_bridge_edge_cases(self):
        self.add_poll("p1", FIRST_POLL, NOW - 2 * DAY)
        statuses = self.build_mapping()
        self.assertEqual(self.bridge(), {
            "TRIP:5000.1": ("5000.1", "g1", 1, "MATCHED"),
            "TRIP:5000.10": ("5000.10", None, 0, "UNMATCHED_TRIP"),  # not 5000.1
            "TRIP:6000.01": ("6000.01", "g2", 1, "MATCHED"),
            "TRIP:7000.01": ("7000.01", None, 2, "AMBIGUOUS"),
            "TRIP:8000.01": ("8000.01", "g6", 1, "MATCHED"),         # padded short_name
            "TRIP:9999.99": ("9999.99", None, 0, "UNMATCHED_TRIP"),
            "GBFS:g3": (None, "g3", 0, "UNMATCHED_GBFS"),            # no short_name
            "GBFS:g4": (None, "g4", 2, "AMBIGUOUS"),
            "GBFS:g5": (None, "g5", 2, "AMBIGUOUS"),
            "GBFS:g7": (None, "g7", 1, "UNMATCHED_GBFS"),            # no trips
        })
        self.assertEqual(statuses["station_id_bridge_current_no_ambiguous"], "warn")
        self.assertEqual(statuses["station_id_bridge_current_match_rate"], "warn")

        # Joining trips to the bridge must keep the number of trips.
        [[joined]] = self.sql(
            f"SELECT count(*) FROM {CATALOG}.{self.silver}.trips t "
            f"LEFT JOIN {CATALOG}.{self.gold}.station_id_bridge_current b "
            "ON t.start_station_id = b.trip_station_id")
        self.assertEqual(joined, len(TRIPS))

    def test_snapshot_history(self):
        first, second, third = NOW - 3 * DAY, NOW - 2 * DAY, NOW + DAY
        self.add_poll("p1", FIRST_POLL, first)
        self.build_mapping()
        opened = self.history()
        self.assertEqual({row[0] for row in opened}, set(FIRST_POLL))
        self.assertTrue(all(row[3] for row in opened))

        self.build_mapping()
        self.assertEqual(self.history(), opened, "rerun on the same poll must change nothing")

        # g1 changes id, g2 disappears, g8 is new; the partial poll is ignored.
        self.add_poll("p2", CHANGED_POLL, second)
        self.add_poll("p2-partial", {"g1": "1.1"}, second + timedelta(hours=1))
        statuses = self.build_mapping()
        self.assertEqual(statuses["gbfs_station_information_current_is_newest_poll"], "warn")
        rows = self.history()
        self.assertEqual([r for r in rows if r[0] == "g1"], [
            ("g1", "5000.1", first.timestamp(), False),
            ("g1", "5000.2", second.timestamp(), True)])
        self.assertEqual([r for r in rows if r[0] == "g2"],
                         [("g2", "6000.01", first.timestamp(), False)])
        self.assertEqual([r for r in rows if r[0] == "g8"],
                         [("g8", "8100.01", second.timestamp(), True)])
        self.assertEqual(len(rows), len(FIRST_POLL) + 2)

        self.add_poll("p3", {**CHANGED_POLL, "g2": "6000.01"}, third)
        self.build_mapping()
        self.assertEqual([r for r in self.history() if r[0] == "g2"], [
            ("g2", "6000.01", first.timestamp(), False),
            ("g2", "6000.01", third.timestamp(), True)])

    def test_empty_station_list_does_not_close_history(self):
        self.add_poll("p1", FIRST_POLL, NOW - DAY)
        self.build_mapping()
        before = self.history()
        self.sql(f"DELETE FROM {CATALOG}.{self.silver}.gbfs_station_information")
        code, statuses = self.dbt("build", *MAPPING)
        self.assertEqual(code, 1)
        self.assertEqual(statuses["station_mapping_snapshot"], "skipped")
        self.assertEqual(statuses["station_id_bridge_current"], "skipped")
        self.assertEqual(self.history(), before)

    def test_station_hourly_metrics_tests_detect_bad_rows(self):
        names = ("station_hourly_metrics_grain_unique",
                 "station_hourly_metrics_reconciles_silver_trips")
        code, _ = self.dbt("run", "--select", "station_hourly_metrics")
        self.assertEqual(code, 0, self.output)
        code, statuses = self.dbt("test", "--select", *names)
        self.assertEqual((code, statuses), (0, dict.fromkeys(names, "pass")), self.output)

        # Duplicate the missing-station row: both tests must notice.
        table = f"{CATALOG}.{self.gold}.station_hourly_metrics"
        self.sql(f"INSERT INTO {table} SELECT * FROM {table} WHERE station_id IS NULL")
        code, statuses = self.dbt("test", "--select", *names)
        self.assertEqual((code, statuses), (1, dict.fromkeys(names, "fail")), self.output)


if __name__ == "__main__":
    unittest.main()
