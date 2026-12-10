"""BAT-07 .. BAT-11: the Silver trips job end to end on Spark 3.5.6 + Iceberg 1.9.2.

Staged input is built by the real manifest code and loaded by the real Bronze job
(batch/jobs/trips_bronze.py), then batch/jobs/trips_silver.py runs against the same
Iceberg Hadoop catalog. Covers the review findings of PR #45:
  F1 source generation of each month (stale, re-staged, tampered input refused)
  F2 row numbers counted with Bronze's CSV parser (quoted CRLF/LF, "" quotes, blank lines)
  F3 local columns are Iceberg `timestamp`, UTC columns `timestamptz`, under any session zone
  F5 conflict_fields with NULL against the literal "NULL"
  K1 validate before publishing, run ids on both commits, interruption and rerun
"""
import json
import shutil
import tempfile
import unittest
import zipfile
from unittest import mock
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from batch.jobs import trips_bronze as bronze_job
from batch.jobs import trips_silver as job
from batch.utils.row_numbers import RowNumberError
from batch.utils.source_provenance import SourceIdentityError
from ingestion.trip_history import manifest as man
from tests.batch import spark_support
from tests.batch.silver_fixtures import (
    FULL_AUDIT, FULL_SILVER_IDS, MARCH, NOVEMBER, NOVEMBER_V2, TRIP_COLUMNS, csv_file, rec,
)
from tests.batch.spark_support import SessionZoneMixin


def utc_us(*args):
    return int(datetime(*args, tzinfo=timezone.utc).timestamp() * 1_000_000)


class SilverCase(SessionZoneMixin, unittest.TestCase):
    def setUp(self):
        self.spark = spark_support.session()
        for table in (job.SILVER, job.AUDIT, job.BRONZE):
            self.spark.sql(f"DROP TABLE IF EXISTS {table}")
        self.spark.conf.set("spark.sql.session.timeZone", "UTC")
        job.configure(self.spark)
        self.raw = Path(tempfile.mkdtemp(dir=spark_support.TMP.name))
        self.raw_root = "file://" + str(self.raw)

    def tearDown(self):
        self.spark.conf.unset("spark.sql.csv.parser.columnPruning.enabled")
        shutil.rmtree(self.raw, ignore_errors=True)

    # --- fixtures: staging exactly as the downloader lays it out, Bronze by the real job ---

    def stage(self, ym, members):
        work = Path(tempfile.mkdtemp(dir=spark_support.TMP.name))
        zpath = work / f"{ym.replace('-', '')}-citibike-tripdata.zip"
        with zipfile.ZipFile(zpath, "w") as z:
            for name, data in members:
                z.writestr(name, data)
        y, m = ym.split("-")
        manifest, files = man.inspect_and_extract_zip(
            zpath, work / "x", "http://fixture/" + zpath.name, ym,
            raw_key=f"trip_history/nyc/year={y}/month={m}/{zpath.name}",
            staging_prefix=f"trip_history/staging/{ym}")
        for member, path in zip(manifest.csv_members, files):
            dest = self.raw / member.staged_key
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, dest)
            member.object_etag = "etag"
        manifest.status = man.STATUS_READY
        target = self.raw / f"trip_history/nyc/year={y}/month={m}/manifest.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(json.loads(manifest.to_json()), indent=2))
        shutil.rmtree(work)
        return manifest

    def load(self, ym, members):
        manifest = self.stage(ym, members)
        self.assertEqual(bronze_job.run_bronze(self.spark, [ym], self.raw_root), {})
        return manifest

    def run_silver(self, **kwargs):
        return job.run_silver(self.spark, self.raw_root, **kwargs)

    def failing_run(self, **kwargs):
        with self.assertRaises(job.SilverFailure) as ctx:
            self.run_silver(**kwargs)
        return ctx.exception

    # --- reading the published tables ---

    def audit(self):
        return sorted((r.ride_id, r.source_month, r.source_file, r.row_number, r.conflict_fields)
                      for r in self.spark.table(job.AUDIT).collect())

    def silver_content(self):
        """Every column except the run timestamp; instants as epoch microseconds."""
        cols = [c for c in job.SILVER_COLUMNS if c not in ("silver_processed_at",)]
        df = self.spark.table(job.SILVER).select(*[
            F.unix_micros(c).alias(c) if c.endswith("_utc") else F.col(c) for c in cols])
        return sorted(tuple(r) for r in df.collect())

    def audit_content(self):
        cols = [c for c in job.AUDIT_SCHEMA if c[0] != "detected_at"]
        return sorted(tuple(r) for r in self.spark.table(job.AUDIT).select(*[c for c, _ in cols]).collect())

    def snapshot_ids(self, table):
        return [r.snapshot_id for r in self.spark.sql(
            f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at").collect()]


class SilverJobTest(SilverCase):
    def load_all(self):
        self.load("2026-03", MARCH)
        self.load("2026-11", NOVEMBER)  # the latest Bronze snapshot is November's

    def test_complete_run(self):
        self.load_all()
        stats = self.run_silver(run_id="run-1")
        self.assertEqual((stats["silver_rows"], stats["conflict_records"], stats["conflict_ride_ids"],
                          stats["rejected_without_ride_id"]), (8, 7, 3, 1))

        # BAT-09 / F2 / F5: nine columns, logical record numbers, every differing field.
        self.assertEqual(self.spark.table(job.AUDIT).columns, job.AUDIT_COLUMNS)
        self.assertEqual(self.audit(), FULL_AUDIT)
        statuses = {r.resolution_status for r in self.spark.table(job.AUDIT).collect()}
        self.assertEqual(statuses, {"EXCLUDED_FROM_SILVER"})

        rows = {r.ride_id: r for r in self.spark.table(job.SILVER).select(
            "*", F.unix_micros("started_at_utc").alias("start_us"),
            F.unix_micros("ended_at_utc").alias("end_us")).collect()}
        self.assertEqual(sorted(rows), FULL_SILVER_IDS)
        self.assertEqual(rows["D1"].source_file, "mar-a.csv")  # identical duplicate: first file kept
        self.assertIsNone(rows["Q1"].start_station_id)          # quoted "" is NULL, as in Bronze
        # BAT-10 / BAT-11: wall clock kept; instant only when certain.
        c1 = rows["C1"]
        self.assertEqual((c1.started_at_local, c1.started_tz_status, c1.start_us),
                         (datetime(2026, 3, 8, 1, 30), "OK", utc_us(2026, 3, 8, 6, 30)))
        self.assertEqual((c1.ended_tz_status, c1.end_us), ("OK", utc_us(2026, 3, 8, 7, 10)))
        self.assertEqual((c1.start_date.isoformat(), c1.start_hour, c1.trip_validity), ("2026-03-08", 1, "OK"))
        g1 = rows["G1"]
        self.assertEqual((g1.started_at_local, g1.started_tz_status, g1.started_at_utc, g1.trip_validity),
                         (datetime(2026, 3, 8, 2, 30), "NONEXISTENT", None, "UNCERTAIN"))
        a1 = rows["A1"]
        self.assertEqual((a1.started_at_local, a1.started_tz_status, a1.started_at_utc, a1.trip_validity),
                         (datetime(2026, 11, 1, 1, 30), "AMBIGUOUS", None, "UNCERTAIN"))
        self.assertEqual(a1.end_us, utc_us(2026, 11, 1, 7, 10))
        e1 = rows["E1"]
        self.assertEqual((e1.started_at_local, e1.start_us, e1.start_date.isoformat()),
                         (datetime(2026, 3, 31, 23, 59, 59, 999000), utc_us(2026, 4, 1, 3, 59, 59, 999000),
                          "2026-03-31"))
        self.assertEqual(rows["B1"].trip_validity, "ENDED_BEFORE_STARTED")
        self.assertEqual((rows["U1"].started_at_local, rows["U1"].trip_validity), (None, "UNPARSABLE"))

        # K1: both commits carry the run id and the Bronze snapshot they were computed from.
        state = job.publication_state(self.spark)
        self.assertEqual(state["state"], job.COMPLETE)
        bronze_head = bronze_job.current_snapshot_id(self.spark, job.BRONZE)
        for table in ("audit", "silver"):
            self.assertEqual(state[table]["run_id"], "run-1")
            self.assertEqual(state[table]["bronze_snapshot_id"], str(bronze_head))

    def test_iceberg_types_and_reading_from_other_session_zones(self):
        """F3: the stored Iceberg types, and what a reader in another time zone sees."""
        self.load_all()
        self.run_silver()
        types = {f.name(): f.type().toString()
                 for f in job._iceberg_table(self.spark, job.SILVER).schema().columns()}
        self.assertEqual({k: types[k] for k in ("started_at_local", "ended_at_local", "started_at_utc",
                                                 "ended_at_utc", "silver_processed_at")},
                         {"started_at_local": "timestamp", "ended_at_local": "timestamp",
                          "started_at_utc": "timestamptz", "ended_at_utc": "timestamptz",
                          "silver_processed_at": "timestamptz"})
        audit_types = {f.name(): f.type().toString()
                       for f in job._iceberg_table(self.spark, job.AUDIT).schema().columns()}
        self.assertEqual((audit_types["detected_at"], audit_types["row_number"]), ("timestamptz", "long"))

        def read():
            return self.spark.table(job.SILVER).where("ride_id = 'C1'").select(
                F.col("started_at_local").cast("string").alias("local"),
                F.unix_micros("started_at_utc").alias("us"),
                F.col("started_at_utc").cast("string").alias("utc_shown")).first()

        utc, ny, hcm = (self.in_zone(z, read) for z in ("UTC", "America/New_York", "Asia/Ho_Chi_Minh"))
        # The wall clock reads the same everywhere; the instant is the same instant,
        # rendered in each reader's zone.
        self.assertEqual({utc.local, ny.local, hcm.local}, {"2026-03-08 01:30:00"})
        self.assertEqual({utc.us, ny.us, hcm.us}, {utc_us(2026, 3, 8, 6, 30)})
        self.assertEqual((utc.utc_shown, ny.utc_shown, hcm.utc_shown),
                         ("2026-03-08 06:30:00", "2026-03-08 01:30:00", "2026-03-08 13:30:00"))

    def test_rerun_is_deterministic_and_independent_of_the_session_zone(self):
        self.load_all()
        self.run_silver(run_id="r1")
        first_silver, first_audit = self.silver_content(), self.audit_content()
        silver_snaps, audit_snaps = self.snapshot_ids(job.SILVER), self.snapshot_ids(job.AUDIT)
        self.in_zone("America/New_York", lambda: self.run_silver(run_id="r2"))
        self.assertEqual(self.silver_content(), first_silver)
        self.assertEqual(self.audit_content(), first_audit)
        # One overwrite commit per table per run, both marked with the new run id.
        self.assertEqual(len(self.snapshot_ids(job.SILVER)), len(silver_snaps) + 1)
        self.assertEqual(len(self.snapshot_ids(job.AUDIT)), len(audit_snaps) + 1)
        state = job.publication_state(self.spark)
        self.assertEqual((state["state"], state["silver"]["run_id"]), (job.COMPLETE, "r2"))

    def test_run_without_conflicts_still_marks_both_tables(self):
        self.load("2026-11", [("nov-a.csv", csv_file([rec("A1"), rec("B1")], "\n"))])
        stats = self.run_silver(run_id="r1")
        self.assertEqual((stats["silver_rows"], stats["conflict_records"]), (2, 0))
        self.assertEqual(self.audit(), [])
        self.assertEqual(job.publication_state(self.spark)["state"], job.COMPLETE)


class SilverSourceTest(SilverCase):
    """F1 / F2: the staged source of each month with conflicts."""

    def assert_unchanged(self, before):
        self.assertEqual({t: self.snapshot_ids(t) for t in (job.SILVER, job.AUDIT)}, before)

    def published(self):
        self.load("2026-03", MARCH)
        self.load("2026-11", NOVEMBER)
        self.run_silver(run_id="good")
        return {t: self.snapshot_ids(t) for t in (job.SILVER, job.AUDIT)}

    def test_restaged_month_is_refused_until_bronze_reloads_it(self):
        before = self.published()
        self.stage("2026-11", NOVEMBER_V2)  # new archive, new generation; Bronze still has the old one
        failure = self.failing_run(run_id="stale")
        self.assertEqual(failure.stage, job.BEFORE_PUBLISH)
        self.assertIsInstance(failure.cause, SourceIdentityError)
        self.assertIn("2026-11", str(failure.cause))
        self.assertIn("re-staged after Bronze", str(failure.cause))
        self.assert_unchanged(before)
        self.assertEqual(job.publication_state(self.spark)["silver"]["run_id"], "good")

        self.assertEqual(bronze_job.run_bronze(self.spark, ["2026-11"], self.raw_root), {})
        self.run_silver(run_id="after-bronze")
        self.assertEqual(self.audit(), FULL_AUDIT)

    def test_tampered_staged_object_of_the_same_size_is_refused(self):
        before = self.published()
        manifest = json.loads((self.raw / "trip_history/nyc/year=2026/month=11/manifest.json").read_text())
        staged = self.raw / manifest["csv_members"][0]["staged_key"]
        data = staged.read_bytes()
        staged.write_bytes(data.replace(b"casual", b"Casual", 1))
        failure = self.failing_run(run_id="tampered")
        self.assertEqual(failure.stage, job.BEFORE_PUBLISH)
        self.assertIsInstance(failure.cause, SourceIdentityError)
        self.assertIn("does not match the manifest", str(failure.cause))
        self.assert_unchanged(before)

    def test_bronze_write_without_source_properties_is_unverifiable(self):
        before = self.published()
        # A manual change of the month (no citibike.* properties) after the Bronze load.
        self.spark.sql(f"DELETE FROM {job.BRONZE} WHERE ride_id = 'B1'")
        failure = self.failing_run(run_id="unverifiable")
        self.assertEqual(failure.stage, job.BEFORE_PUBLISH)
        self.assertIsInstance(failure.cause, SourceIdentityError)
        self.assertIn("not written by the Bronze job", str(failure.cause))
        self.assert_unchanged(before)

    def test_staged_record_numbers_follow_the_bronze_parser(self):
        """Quoted CRLF reads as LF in Spark (Bronze); Python's csv keeps CRLF. Numbers are logical."""
        manifest = self.load("2026-03", MARCH)
        member = next(m for m in manifest.csv_members if m.source_file == "mar-a.csv")
        uri = f"{self.raw_root}/{member.staged_key}"
        total, found = job.read_staged_records(self.spark, uri, {"X1", "Q1"})
        self.assertEqual(total, member.row_count)
        self.assertEqual([n for n, _ in found["X1"]], [3, 5, 7])
        self.assertEqual(found["X1"][0][1][4], "Line\nBreak")
        self.assertEqual(found["Q1"][0][1][4:6], ('Say "Hi", St', None))
        bronze = {tuple(r[c] for c in TRIP_COLUMNS) for r in self.spark.table(job.BRONZE).where(
            "ride_id IN ('X1', 'Q1') AND source_file = 'mar-a.csv'").collect()}
        self.assertEqual({v for rows in found.values() for _, v in rows}, bronze)

    def test_conflict_that_does_not_match_the_staged_file_is_refused(self):
        self.load("2026-03", MARCH)
        before_bronze = self.snapshot_ids(job.BRONZE)
        # Bronze gains a record the staged file does not have, recorded as a Bronze load
        # of the same generation (simulates a mismatch the generation check cannot see).
        summary = self.spark.sql(f"SELECT summary FROM {job.BRONZE}.snapshots").collect()[-1].summary
        extra = self.spark.table(job.BRONZE).where("ride_id = 'C1'").withColumn("end_lat", F.lit("0"))
        (extra.writeTo(job.BRONZE)
              .option("snapshot-property.citibike.source-month", "2026-03")
              .option("snapshot-property.citibike.archive-sha256", summary["citibike.archive-sha256"])
              .option("snapshot-property.citibike.staging-generation", summary["citibike.staging-generation"])
              .append())
        self.assertEqual(len(self.snapshot_ids(job.BRONZE)), len(before_bronze) + 1)
        failure = self.failing_run()
        self.assertEqual(failure.stage, job.BEFORE_PUBLISH)
        self.assertIsInstance(failure.cause, RowNumberError)
        self.assertFalse(self.spark.catalog.tableExists(job.SILVER))


class SilverPublicationTest(SilverCase):
    """K1: two commits, a recoverable convention, and what readers see in between."""

    def test_interruption_between_commits_is_visible_and_rerun_recovers(self):
        self.load("2026-03", MARCH)
        self.run_silver(run_id="r1")
        silver_r1, audit_r1 = self.silver_content(), self.audit()
        self.assertIn("X2", [row[0] for row in silver_r1])  # one record so far: clean

        self.load("2026-11", NOVEMBER)  # X2 now conflicts; new trips arrive

        def crash():
            raise RuntimeError("simulated crash between the two commits")

        failure = self.failing_run(run_id="r2", after_audit_commit=crash)
        self.assertEqual(failure.stage, job.SILVER_COMMIT)
        state = job.publication_state(self.spark)
        self.assertEqual(state["state"], job.PARTIAL)
        self.assertEqual((state["audit"]["run_id"], state["silver"]["run_id"]), ("r2", "r1"))
        self.assertEqual(job.status_report(self.spark)[1], 1)  # downstream gate stays closed
        self.assertEqual(self.audit(), FULL_AUDIT)               # step 1/2 is visible
        self.assertEqual(self.silver_content(), silver_r1)        # silver is still r1, whole
        self.assertNotEqual(self.audit(), audit_r1)

        self.run_silver(run_id="r3")
        state = job.publication_state(self.spark)
        self.assertEqual((state["state"], state["audit"]["run_id"], state["silver"]["run_id"]),
                         (job.COMPLETE, "r3", "r3"))
        self.assertEqual(job.status_report(self.spark)[1], 0)  # gate opens only now
        self.assertEqual(self.audit(), FULL_AUDIT)
        self.assertEqual(sorted(row[0] for row in self.silver_content()), FULL_SILVER_IDS)

    def test_unreadable_state_is_unknown_and_closes_the_gate(self):
        """Consumer contract: an error reading the state is UNKNOWN (exit 1), never COMPLETE."""
        with mock.patch.object(job, "publication_state", side_effect=RuntimeError("catalog unreachable")):
            state, code = job.status_report(self.spark)
        self.assertEqual((state["state"], code), (job.UNKNOWN, 1))
        self.assertIn("catalog unreachable", state["error"])
        self.assertEqual(job.status_report(self.spark), ({"state": job.EMPTY, "audit": None, "silver": None}, 1))

    def test_failure_before_publication_changes_nothing(self):
        self.load("2026-03", MARCH)
        self.run_silver(run_id="r1")
        before = {t: self.snapshot_ids(t) for t in (job.SILVER, job.AUDIT)}
        # The staged CSV disappears: row numbers cannot be computed.
        for path in self.raw.glob("trip_history/staging/2026-03/*/mar-a.csv"):
            path.unlink()
        failure = self.failing_run(run_id="r2")
        self.assertEqual(failure.stage, job.BEFORE_PUBLISH)
        self.assertEqual({t: self.snapshot_ids(t) for t in (job.SILVER, job.AUDIT)}, before)
        self.assertEqual(job.publication_state(self.spark)["silver"]["run_id"], "r1")

    def test_existing_table_with_old_timestamp_types_is_kept_and_refused(self):
        """F3: a development table from the previous version (local columns as timestamptz)."""
        self.load("2026-03", MARCH)
        old = [(n, "timestamp" if n.endswith("_local") else t) for n, t in job.SILVER_SCHEMA]
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
        self.spark.sql(job.ddl(job.SILVER, old))
        self.spark.sql(f"INSERT INTO {job.SILVER} VALUES ('legacy'{', NULL' * (len(old) - 1)})")
        before = self.snapshot_ids(job.SILVER)
        failure = self.failing_run(run_id="r1")
        self.assertEqual(failure.stage, job.BEFORE_PUBLISH)
        self.assertIn("different schema", str(failure.cause))
        self.assertIn("RENAME TO", str(failure.cause))
        self.assertEqual(self.snapshot_ids(job.SILVER), before)
        self.assertEqual([r.ride_id for r in self.spark.table(job.SILVER).collect()], ["legacy"])
        self.assertFalse(self.spark.catalog.tableExists(job.AUDIT))

    def test_not_null_column_in_either_table_is_refused_before_any_commit(self):
        """Same names and types but a required (NOT NULL) column: rejected before either commit.

        Without the nullability check the audit committed (1/2) and silver.trips then failed,
        since the job writes NULLs (no UTC instant in a DST gap) into the required column.
        """
        self.load("2026-03", MARCH)
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
        cases = [(job.SILVER, "started_at_utc"), (job.AUDIT, "row_number")]
        for table, required in cases:
            with self.subTest(table=table, required=required):
                for t in (job.SILVER, job.AUDIT):
                    self.spark.sql(f"DROP TABLE IF EXISTS {t}")
                for t, schema in ((job.SILVER, job.SILVER_SCHEMA), (job.AUDIT, job.AUDIT_SCHEMA)):
                    cols = [(n, f"{k} NOT NULL" if (t, n) == (table, required) else k) for n, k in schema]
                    self.spark.sql(job.ddl(t, cols))
                seed = {"ride_id": "'existing'", "started_at_utc": "TIMESTAMP '2026-01-01 00:00:00'",
                        "row_number": "1"}
                for t, schema in ((job.SILVER, job.SILVER_SCHEMA), (job.AUDIT, job.AUDIT_SCHEMA)):
                    values = ", ".join(seed.get(n, "NULL") for n, _ in schema)
                    self.spark.sql(f"INSERT INTO {t} VALUES ({values})")
                before = {t: (self.snapshot_ids(t), sorted(map(tuple, self.spark.table(t).collect())))
                          for t in (job.SILVER, job.AUDIT)}

                failure = self.failing_run(run_id="r-incompatible")
                self.assertEqual(failure.stage, job.BEFORE_PUBLISH)
                self.assertIn(f"{required}", str(failure.cause))
                self.assertIn("NOT NULL", str(failure.cause))
                after = {t: (self.snapshot_ids(t), sorted(map(tuple, self.spark.table(t).collect())))
                         for t in (job.SILVER, job.AUDIT)}
                self.assertEqual(after, before)
                self.assertNotEqual(job.publication_state(self.spark)["state"], job.COMPLETE)


if __name__ == "__main__":
    unittest.main()
