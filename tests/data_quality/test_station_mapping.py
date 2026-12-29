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
import sys
import shutil

import boto3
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
        self.bucket = f"mod02-itest-{run}"
        self.s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"])
        self.s3.create_bucket(Bucket=self.bucket)
        self.addCleanup(self.s3.close)
        self.addCleanup(self.drop_bucket)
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

    def drop_bucket(self):
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket):
            for obj in page.get("Contents", []):
                self.s3.delete_object(Bucket=self.bucket, Key=obj["Key"])
        self.s3.delete_bucket(Bucket=self.bucket)

    def drop_schema(self, schema):
        for (table,) in self.sql(f"SHOW TABLES FROM {CATALOG}.{schema}"):
            self.sql(f'DROP TABLE {CATALOG}.{schema}."{table}"')
        self.sql(f"DROP SCHEMA {CATALOG}.{schema}")

    def sql(self, statement):
        cursor = self.connection.cursor()
        cursor.execute(statement)
        return cursor.fetchall()

    def add_poll(self, poll_id, stations, collected_at, arrived_ids=None):
        envelope = {"poll_id": poll_id, "collected_at": collected_at.isoformat(),
                    "payload": {"data": {"stations": [{"station_id": s} for s in stations]}}}
        key = f"gbfs/station_information/date={collected_at:%Y-%m-%d}/{poll_id}/raw.json"
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=json.dumps(envelope).encode())
        observed = stations if arrived_ids is None else {s: stations[s] for s in arrived_ids}
        self.insert_poll_rows(poll_id, observed, collected_at)

    def insert_poll_rows(self, poll_id, stations, collected_at):
        stamp = collected_at.strftime("%Y-%m-%d %H:%M:%S") + " UTC"
        rows = ", ".join(
            f"('{station}', '{poll_id}', TIMESTAMP '{stamp}', 'Station {station}', "
            f"{literal(short_name)}, 40.7, -74.0, 20)"
            for station, short_name in stations.items())
        self.sql(f"INSERT INTO {CATALOG}.{self.silver}.gbfs_station_information VALUES {rows}")

    def dbt(self, *arguments, direct=False, proof=None):
        """Run dbt; return (exit code, {node name: status})."""
        target = Path(self.workdir.name, "target")
        guarded = not direct and (arguments[0] == "snapshot" or any(
            "station_id_bridge_current" in a or "station_mapping_snapshot" in a for a in arguments))
        executable = [sys.executable, "-m", "models.station_mapping"] if guarded else ["dbt"]
        variables = {"silver_schema": self.silver}
        if proof is not None:
            variables["station_information_poll_proof"] = proof
        extra = ["--silver-schema", self.silver] if guarded else []
        report_path = target / "run_results.json"
        report_path.unlink(missing_ok=True)
        result = subprocess.run(
            [*executable, *arguments, *extra, "--project-dir", str(PROJECT),
             "--profiles-dir", self.workdir.name, "--target-path", str(target),
             "--log-path", self.workdir.name, "--no-partial-parse",
             "--vars", json.dumps(variables)],
            capture_output=True, text=True,
            env={**os.environ, "RAW_BUCKET": self.bucket, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})
        self.assertIn(result.returncode, (0, 1), result.stdout + result.stderr)
        self.output = result.stdout + result.stderr
        evidence_root = os.getenv("PR63_EVIDENCE_DIR")
        if evidence_root:
            self.evidence_run = getattr(self, "evidence_run", 0) + 1
            evidence = Path(evidence_root) / self._testMethodName / str(self.evidence_run)
            evidence.mkdir(parents=True, exist_ok=True)
            (evidence / "output.log").write_text(self.output)
            for name in ("run_results.json", "manifest.json"):
                if (target / name).exists():
                    shutil.copyfile(target / name, evidence / name)
            dbt_log = Path(self.workdir.name) / "dbt.log"
            if dbt_log.exists():
                shutil.copyfile(dbt_log, evidence / "dbt.log")
        if not report_path.exists():
            return result.returncode, {}
        report = json.loads(report_path.read_text())
        return result.returncode, {
            r["unique_id"].split(".")[3 if r["unique_id"].startswith("unit_test.") else 2]: r["status"] for r in report["results"]}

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
        self.build_mapping()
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
        self.assertIn("MAPPING_REFUSED", self.output)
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

    def add_trip(self, ride, start, end):
        self.sql(f"INSERT INTO {CATALOG}.{self.silver}.trips VALUES ('{ride}', '5000.1', '7000.01', "
                 f"TIMESTAMP '{start}', TIMESTAMP '{end}', 'OK', 'OK', DATE '{start[:10]}', "
                 f"{int(start[11:13])}, 'OK')")

    def metrics(self):
        return sorted((tuple(row) for row in self.sql(
            "SELECT station_id, CAST(trip_date AS varchar), trip_hour, direction, trip_count "
            f"FROM {CATALOG}.{self.gold}.station_hourly_metrics")), key=str)

    def gold_tables(self):
        return {row[0] for row in self.sql(f"SHOW TABLES FROM {CATALOG}.{self.gold}")}

    def test_station_hourly_metrics_monthly_rebuild(self):
        build = ("run", "--select", "station_hourly_metrics")
        trips = f"{CATALOG}.{self.silver}.trips"
        # Each end belongs to the month of its own date, also across a month or year end.
        self.add_trip("N1", "2025-12-31 23:55:00", "2026-01-01 00:05:00")
        self.add_trip("N2", "2026-03-31 23:50:00", "2026-04-01 00:10:00")
        expected = sorted([
            ("5000.1", "2025-12-31", 23, "START", 1), ("7000.01", "2026-01-01", 0, "END", 1),
            ("5000.1", "2026-03-10", 8, "START", 1), ("7000.01", "2026-03-10", 8, "END", 1),
            ("5000.10", "2026-03-10", 8, "START", 1), ("8000.01", "2026-03-10", 9, "END", 1),
            (None, "2026-03-10", 8, "START", 2), ("9999.99", "2026-03-10", 8, "END", 1),
            ("8000.01", "2026-03-10", 8, "END", 1),
            ("5000.1", "2026-03-31", 23, "START", 1), ("7000.01", "2026-04-01", 0, "END", 1),
            ("5000.1", "2026-11-01", 0, "START", 1),
        ], key=str)
        code, _ = self.dbt(*build)
        self.assertEqual(code, 0, self.output)
        self.assertEqual(self.metrics(), expected)
        for month in ("2025-12", "2026-01", "2026-03", "2026-04", "2026-11"):
            self.assertIn(f"/5: {month}", self.output)

        code, _ = self.dbt(*build)
        self.assertEqual(code, 0, self.output)
        self.assertEqual(self.metrics(), expected, "a rerun must replace counts, not add to them")

        # November fails after the earlier months are written: readers keep the old table.
        self.sql(f"DELETE FROM {trips} WHERE ride_id = 'N1'")
        self.sql(f"ALTER TABLE {trips} RENAME TO {trips}_real")
        self.sql(f"CREATE VIEW {trips} AS SELECT ride_id, start_station_id, end_station_id, "
                 "started_at_local, ended_at_local, started_tz_status, ended_tz_status, start_date, "
                 "IF(start_date >= DATE '2026-11-01', 1 / (start_hour - start_hour), start_hour) "
                 f"AS start_hour, trip_validity FROM {trips}_real")
        try:
            code, _ = self.dbt(*build)
        finally:
            self.sql(f"DROP VIEW {trips}")
            self.sql(f"ALTER TABLE {trips}_real RENAME TO {trips}")
        self.assertEqual(code, 1, self.output)
        self.assertIn("/3: 2026-11", self.output)
        self.assertEqual(self.metrics(), expected, "a failed build must not publish some months")

        # The next good build drops the leftovers and the months that Silver no longer has.
        code, _ = self.dbt(*build)
        self.assertEqual(code, 0, self.output)
        self.assertEqual(self.metrics(), [r for r in expected if r[1] not in ("2025-12-31", "2026-01-01")])
        self.assertEqual(self.gold_tables(), {"station_hourly_metrics"})

    def test_station_hourly_metrics_with_empty_silver(self):
        self.sql(f"DELETE FROM {CATALOG}.{self.silver}.trips")
        code, _ = self.dbt("run", "--select", "station_hourly_metrics")
        self.assertEqual(code, 0, self.output)
        self.assertEqual(self.metrics(), [])
        code, statuses = self.dbt("test", "--select", "station_hourly_metrics_grain_unique",
                                  "station_hourly_metrics_reconciles_silver_trips")
        self.assertEqual((code, set(statuses.values())), (0, {"pass"}), self.output)


    def test_partial_poll_refusal_completion_removal_and_return(self):
        stations = {f"g{i}": f"s{i}" for i in range(100)}
        first, second = NOW - 5 * DAY, NOW - 4 * DAY
        self.add_poll("full100", stations, first)
        self.build_mapping()
        before = self.history()
        current = f"{CATALOG}.{self.gold}.gbfs_station_information_current"
        before_current = self.sql(f"SELECT * FROM {current} ORDER BY station_id")
        self.add_poll("partial95", stations, second, arrived_ids=list(stations)[:95])
        code, _ = self.dbt("build", *MAPPING)
        self.assertEqual(code, 1, self.output)
        self.assertIn("MAPPING_REFUSED", self.output)
        self.assertEqual(self.history(), before)
        self.assertEqual(self.sql(f"SELECT * FROM {current} ORDER BY station_id"), before_current)

        self.insert_poll_rows("partial95", {s: stations[s] for s in list(stations)[95:]}, second)
        self.build_mapping()
        self.assertEqual(self.history(), before, "no false close/reopen after completion")
        self.assertEqual(self.sql(f"SELECT count(*) FROM {current}"), [[100]])
        self.build_mapping()
        self.assertEqual(self.history(), before, "rerun must not add versions")

        removed = dict(list(stations.items())[:80])
        self.add_poll("real_removal80", removed, NOW - 3 * DAY)
        self.build_mapping()
        self.assertEqual(self.sql(f"SELECT count(*) FROM {current}"), [[80]])
        self.assertEqual(sum(row[3] for row in self.history()), 80)

        self.add_poll("real_return100", stations, NOW - 2 * DAY)
        statuses = self.build_mapping()
        self.assertEqual(sum(row[3] for row in self.history()), 100)
        self.assertEqual(len(self.history()), 120)
        self.assertEqual(statuses["station_mapping_snapshot_scd2_valid"], "pass")
        self.assertEqual(statuses["station_mapping_snapshot_no_overlap"], "warn")

    def test_direct_snapshot_and_wrong_proof_cannot_bypass_guard(self):
        from models.station_mapping import prepare_poll_proof
        self.add_poll("p1", FIRST_POLL, NOW - DAY)
        self.build_mapping()
        before = self.history()
        code, _ = self.dbt("snapshot", "--select", "station_mapping_snapshot", direct=True)
        self.assertEqual(code, 1, self.output)
        self.assertIn("MAPPING_REFUSED", self.output)
        self.assertEqual(self.history(), before)

        proof = prepare_poll_proof(self.connection, self.s3, self.bucket, CATALOG, self.silver)
        proof["station_ids"] = proof["station_ids"][:-1]
        code, _ = self.dbt("snapshot", "--select", "station_mapping_snapshot", direct=True, proof=proof)
        self.assertEqual(code, 1, self.output)
        self.assertIn("MAPPING_REFUSED", self.output)
        self.assertEqual(self.history(), before)

        proof = prepare_poll_proof(self.connection, self.s3, self.bucket, CATALOG, self.silver)
        self.sql(f"DELETE FROM {CATALOG}.{self.gold}.gbfs_station_information_current WHERE station_id = 'g1'")
        code, _ = self.dbt("snapshot", "--select", "station_mapping_snapshot", direct=True, proof=proof)
        self.assertEqual(code, 1, self.output)
        self.assertIn("MAPPING_REFUSED", self.output)
        self.assertEqual(self.history(), before)

    def test_missing_or_mismatched_raw_refuses_before_publication(self):
        self.add_poll("p1", FIRST_POLL, NOW - DAY)
        self.build_mapping()
        before = self.history()
        p2 = NOW
        self.add_poll("p2", CHANGED_POLL, p2)
        key = f"gbfs/station_information/date={p2:%Y-%m-%d}/p2/raw.json"
        self.s3.delete_object(Bucket=self.bucket, Key=key)
        code, _ = self.dbt("build", *MAPPING)
        self.assertEqual(code, 1, self.output)
        self.assertIn("MAPPING_REFUSED", self.output)
        self.assertEqual(self.history(), before)
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=json.dumps({
            "poll_id": "wrong", "collected_at": p2.isoformat(),
            "payload": {"data": {"stations": [{"station_id": s} for s in CHANGED_POLL]}}}).encode())
        code, _ = self.dbt("build", *MAPPING)
        self.assertEqual(code, 1, self.output)
        self.assertIn("MAPPING_REFUSED", self.output)
        self.assertEqual(self.history(), before)

    def test_gold_authored_dbt_unit_fixtures(self):
        code, statuses = self.dbt("test", "--select", "test_type:unit")
        self.assertEqual(code, 0, self.output)
        self.assertEqual(len(statuses), 2, self.output)
        self.assertEqual(set(statuses.values()), {"pass"}, self.output)


if __name__ == "__main__":
    unittest.main()
