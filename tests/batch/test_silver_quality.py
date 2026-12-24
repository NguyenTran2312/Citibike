"""BAT-12 acceptance tests; real Bronze/Silver jobs and temporary Iceberg tables.

Catches silent record loss, broad dedup, missing audit occurrences, guessed DST
instants, wall-clock duration arithmetic, and replay that changes business data.
"""
import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from batch.jobs import trips_bronze as bronze_job
from batch.jobs import trips_silver as job
from tests.batch.quality_oracle import reconcile
from tests.batch.silver_fixtures import FULL_AUDIT, FULL_AUDIT_SOURCES, MARCH, NOVEMBER, csv_file, rec
from tests.batch.spark_support import SESSION_ZONES
from tests.batch.test_trips_silver import SilverCase


COUNTS = dict(bronze_records=17, silver_rows=8, clean_duplicate_records=1,
              conflict_records=7, conflict_ride_ids=3, rejected_without_ride_id=1)


class SilverQualityTest(SilverCase):
    def load_fixture(self):
        self.load("2026-03", MARCH)
        self.load("2026-11", NOVEMBER)

    def records(self, table):
        return [r.asDict() for r in self.spark.table(table).collect()]

    def inputs_outputs(self):
        return tuple(self.records(t) for t in (job.BRONZE, job.SILVER, job.AUDIT))

    def test_every_source_occurrence_reconciles_including_conflict_duplicates(self):
        self.load_fixture()
        stats = self.run_silver()
        report = reconcile(*self.inputs_outputs(), source_positions=FULL_AUDIT_SOURCES)
        self.assertEqual(report, COUNTS)
        for name in ("silver_rows", "conflict_records", "conflict_ride_ids", "rejected_without_ride_id"):
            self.assertEqual(stats[name], report[name])
        self.assertEqual(self.audit(), FULL_AUDIT)
        # X1 has three source occurrences, including two identical variants.
        self.assertEqual(sum(r[0] == "X1" for r in self.audit()), 3)
        print("BAT12_RECONCILIATION=" + json.dumps(report, sort_keys=True), flush=True)

    def test_oracle_detects_equal_count_key_substitution_duplicate_and_lost_audit(self):
        self.load_fixture()
        self.run_silver()
        bronze, silver, audit = self.inputs_outputs()
        wrong_key = [dict(row) for row in silver]
        wrong_key[0]["ride_id"] = "not-in-source"
        duplicate = [dict(row) for row in silver]
        duplicate[0] = dict(duplicate[1])
        wrong_hash = [dict(row) for row in silver]
        wrong_hash[0]["record_hash"] = "0" * 64
        swapped = [dict(row) for row in audit]
        x1 = {row["row_number"]: row for row in swapped if row["ride_id"] == "X1"}
        x1[3]["record_hash"], x1[5]["record_hash"] = x1[5]["record_hash"], x1[3]["record_hash"]
        for changed_silver, changed_audit in (
                (wrong_key, audit), (duplicate, audit), (wrong_hash, audit),
                (silver, audit[1:]), (silver, audit[:-1] + audit[:1]), (silver, swapped)):
            with self.subTest(silver_keys=[r["ride_id"] for r in changed_silver], audit_rows=len(changed_audit)):
                with self.assertRaises(AssertionError):
                    reconcile(bronze, changed_silver, changed_audit, source_positions=FULL_AUDIT_SOURCES)

    def test_similar_trips_nullable_station_ids_and_blank_keys(self):
        members = [("keys.csv", csv_file([
            rec("legit-1", start_station_id="", end_station_id=""),
            rec("legit-2", start_station_id="", end_station_id=""),
            rec("legit-1", start_station_id="", end_station_id=""),
            rec(""), rec("   "),
        ], "\n"))]
        self.load("2026-03", members)
        stats = self.run_silver()
        rows = self.records(job.SILVER)
        self.assertEqual(sorted(r["ride_id"] for r in rows), ["legit-1", "legit-2"])
        for row in rows:
            self.assertIsNone(row["start_station_id"])
            self.assertIsNone(row["end_station_id"])
        self.assertEqual(reconcile(*self.inputs_outputs()), dict(
            bronze_records=5, silver_rows=2, clean_duplicate_records=1,
            conflict_records=0, conflict_ride_ids=0, rejected_without_ride_id=2))
        self.assertEqual(stats["rejected_without_ride_id"], 2)

    def test_all_rejected_input_publishes_empty_outputs_with_explicit_counts(self):
        self.load("2026-03", [("empty-keys.csv", csv_file([rec(""), rec("   ")], "\n"))])
        stats = self.run_silver()
        self.assertEqual((stats["silver_rows"], stats["conflict_records"], stats["rejected_without_ride_id"]),
                         (0, 0, 2))
        self.assertEqual(reconcile(*self.inputs_outputs())["bronze_records"], 2)
        self.assertEqual(job.status_report(self.spark)[1], 0)

    def test_three_full_bronze_silver_runs_preserve_business_content(self):
        self.load_fixture()
        first = None
        for number, zone in enumerate(SESSION_ZONES):
            # Reuse the exact staged bytes and ready manifests, including archive/generation.
            if number:
                self.assertEqual(bronze_job.run_bronze(
                    self.spark, ["2026-03", "2026-11"], self.raw_root), {})
            stats = self.in_zone(zone, lambda: self.run_silver(run_id="bat12-replay-" + str(number)))
            self.assertEqual(reconcile(*self.inputs_outputs(), source_positions=FULL_AUDIT_SOURCES), COUNTS)
            content = (self.silver_content(), self.audit_content())
            if first is None:
                first = content
            self.assertEqual(content, first)
            state, code = job.status_report(self.spark)
            self.assertEqual((code, state["state"]), (0, "COMPLETE"))
            for table in ("audit", "silver"):
                self.assertEqual(state[table]["run_id"], stats["run_id"])
                self.assertEqual(state[table]["bronze_snapshot_id"], str(stats["bronze_snapshot_id"]))

    def test_prepublication_gate_refuses_duplicate_null_or_lost_silver_keys(self):
        self.load_fixture()
        silver, audit, _, _ = job.prepare(self.spark, self.raw_root, datetime.now(timezone.utc))
        audit_rows = [tuple(r[c] for c in (
            "ride_id", "record_hash", "source_month", "source_file", "row_number",
            "conflict_fields", "resolution_status", "resolution_reason")) for r in audit.collect()]
        changed = (
            silver.unionByName(silver.limit(1)),
            silver.withColumn("ride_id", F.lit(None).cast("string")),
            silver.where("ride_id != 'D1'"),
        )
        for bad in changed:
            with self.subTest(rows=bad.count()):
                with self.assertRaises(job.SilverError):
                    job.validate_outputs(self.spark.table(job.BRONZE), bad, audit, audit_rows)
        self.assertFalse(self.spark.catalog.tableExists(job.SILVER))
        self.assertFalse(self.spark.catalog.tableExists(job.AUDIT))

    def test_dst_boundaries_at_both_endpoints_and_elapsed_duration(self):
        # Hand-derived UTC literals: NY switches -05 -> -04 in March, -04 -> -05 in November.
        # (id, local start/end, statuses, UTC start/end, validity, elapsed microseconds)
        cases = [
            ("spring-cross", "2026-03-08 01:30:00", "2026-03-08 03:10:00", "OK", "OK",
             "2026-03-08 06:30:00", "2026-03-08 07:10:00", "OK", 2400000000),
            ("fall-cross", "2026-11-01 00:30:00", "2026-11-01 02:30:00", "OK", "OK",
             "2026-11-01 04:30:00", "2026-11-01 07:30:00", "OK", 10800000000),
            ("gap-start", "2026-03-08 02:00:00", "2026-03-08 03:00:00", "NONEXISTENT", "OK",
             None, "2026-03-08 07:00:00", "UNCERTAIN", None),
            ("gap-end", "2026-03-08 01:59:59.999999", "2026-03-08 02:59:59.999999", "OK", "NONEXISTENT",
             "2026-03-08 06:59:59.999999", None, "UNCERTAIN", None),
            ("overlap-start", "2026-11-01 01:00:00", "2026-11-01 02:00:00", "AMBIGUOUS", "OK",
             None, "2026-11-01 07:00:00", "UNCERTAIN", None),
            ("overlap-end", "2026-11-01 00:59:59.999999", "2026-11-01 01:59:59.999999", "OK", "AMBIGUOUS",
             "2026-11-01 04:59:59.999999", None, "UNCERTAIN", None),
            ("bad-end", "2026-03-10 08:00:00", "2026-02-30 08:00:00", "OK", None,
             "2026-03-10 12:00:00", None, "UNPARSABLE", None),
            ("reversed", "2026-03-10 08:20:00", "2026-03-10 08:00:00", "OK", "OK",
             "2026-03-10 12:20:00", "2026-03-10 12:00:00", "ENDED_BEFORE_STARTED", -1200000000),
        ]
        self.load("2026-03", [("dst.csv", csv_file([
            rec(c[0], started_at=c[1], ended_at=c[2]) for c in cases], "\n"))])
        self.run_silver()

        def epoch(value):
            if value is None:
                return None
            instant = datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
            delta = instant - datetime(1970, 1, 1, tzinfo=timezone.utc)
            return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds

        def read():
            return {r.ride_id: r for r in self.spark.table(job.SILVER).select(
                "*", F.unix_micros("started_at_utc").alias("start_us"),
                F.unix_micros("ended_at_utc").alias("end_us"),
                (F.unix_micros("ended_at_utc") - F.unix_micros("started_at_utc")).alias("elapsed_us")
            ).collect()}

        for zone in SESSION_ZONES:
            rows = self.in_zone(zone, read)
            self.assertEqual(len(rows), 8)
            for key, start, end, ss, es, su, eu, validity, duration in cases:
                with self.subTest(zone=zone, ride_id=key):
                    row = rows[key]
                    self.assertEqual((row.started_tz_status, row.ended_tz_status), (ss, es))
                    self.assertEqual((row.start_us, row.end_us), (epoch(su), epoch(eu)))
                    self.assertEqual((row.trip_validity, row.elapsed_us), (validity, duration))
                    self.assertEqual(row.started_at_local, datetime.fromisoformat(start))
                    self.assertEqual(row.ended_at_local, None if key == "bad-end" else datetime.fromisoformat(end))
