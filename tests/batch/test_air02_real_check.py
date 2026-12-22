"""Real Spark/Iceberg fixtures for the distributed AIR-02 acceptance checker.

Uses the process-wide Batch session; no independent Spark runtime or fake rows.
"""
import copy

from batch.jobs import trips_bronze as bronze_job
from batch.jobs import trips_silver as silver_job
from tests.batch.silver_fixtures import MARCH, csv_file, rec
from tests.batch.test_trips_silver import SilverCase
from tests.integration import air02_real_check as check


def october(clean_station="300"):
    return [("october.csv", csv_file([
        rec("oct-clean", started_at="2026-10-03 08:00:00", ended_at="2026-10-03 08:20:00",
            start_station_id=clean_station),
        rec("oct-conflict", start_station_id="400"),
        rec("oct-conflict", start_station_id="401"),
    ], "\n"))]


class RealSnapshotCheckTests(SilverCase):
    def initial_capture(self):
        self.load("2026-03", MARCH)
        self.load("2026-10", october())
        self.run_silver()
        return check.capture(self.spark)

    def test_exact_input_rerun_has_new_lineage_and_zero_business_differences(self):
        before = self.initial_capture()
        self.assertEqual(bronze_job.run_bronze(
            self.spark, ["2026-03", "2026-10"], self.raw_root), {})
        self.run_silver()
        after = check.capture(self.spark)
        report = check.compare_snapshots(self.spark, before, after)
        self.assertEqual(report["verdict"], "PASS")
        self.assertTrue(report["silver_run_changed"])
        self.assertEqual(set(before["tables"][check.BRONZE]["source_month_counts"]),
                         {"2026-03", "2026-10"})
        for table in check.TABLES:
            self.assertEqual(report["tables"][table]["before_minus_after"], 0)
            self.assertEqual(report["tables"][table]["after_minus_before"], 0)
            self.assertTrue(report["lineage"][table]["snapshot_changed"])
            columns = report["tables"][table]["business_columns"]
            self.assertNotIn(check.DROP_ONLY[table], columns)
            self.assertIn("source_file", columns)
        self.assertIn("record_hash", report["tables"][check.AUDIT]["business_columns"])
        self.assertIn("row_number", report["tables"][check.AUDIT]["business_columns"])

    def test_changed_business_row_is_detected_at_pinned_versions(self):
        before = self.initial_capture()
        self.load("2026-10", october(clean_station="999"))
        self.run_silver()
        after = check.capture(self.spark)
        report = check.compare_snapshots(self.spark, before, after)
        self.assertEqual(report["verdict"], "FAIL")
        for table in (check.BRONZE, check.SILVER):
            self.assertEqual(report["tables"][table]["before_minus_after"], 1)
            self.assertEqual(report["tables"][table]["after_minus_before"], 1)

    def test_same_snapshots_cannot_claim_fresh_rerun_acceptance(self):
        value = self.initial_capture()
        report = check.compare_snapshots(self.spark, value, value)
        self.assertEqual(report["verdict"], "FAIL")
        self.assertFalse(report["silver_run_changed"])

    def test_unknown_version_and_changed_projection_fail_closed(self):
        value = self.initial_capture()
        unknown = copy.deepcopy(value)
        unknown["tables"][check.BRONZE]["snapshot_id"] = "0"
        for table in (check.SILVER, check.AUDIT):
            unknown["tables"][table]["publication"]["bronze_snapshot_id"] = "0"
        with self.assertRaises(check.RealCheckError):
            check.compare_snapshots(self.spark, unknown, value)
        changed = copy.deepcopy(value)
        changed["tables"][check.AUDIT]["business_columns"].remove("row_number")
        with self.assertRaises(check.RealCheckError):
            check.compare_snapshots(self.spark, value, changed)


    def rerun_capture(self):
        self.assertEqual(bronze_job.run_bronze(
            self.spark, ["2026-03", "2026-10"], self.raw_root), {})
        self.run_silver()
        return check.capture(self.spark)

    def test_two_old_captures_cannot_pass_after_a_newer_publication(self):
        before = self.initial_capture()
        after = self.rerun_capture()
        self.run_silver()
        with self.assertRaisesRegex(check.RealCheckError, "not the current main publication"):
            check.compare_snapshots(self.spark, before, after)

    def test_live_partial_publication_rejects_old_complete_captures(self):
        before = self.initial_capture()
        after = self.rerun_capture()

        def stop_after_audit():
            raise RuntimeError("owned fixture interruption after audit commit")

        with self.assertRaises(silver_job.SilverFailure):
            self.run_silver(after_audit_commit=stop_after_audit)
        with self.assertRaisesRegex(check.RealCheckError, "not COMPLETE"):
            check.compare_snapshots(self.spark, before, after)

    def test_reversed_captures_cannot_establish_ancestry(self):
        before = self.initial_capture()
        after = self.rerun_capture()
        # BEFORE is the newer publication; AFTER is made current again by a
        # controlled fixture rollback. UUIDs and business content still match.
        for name in check.TABLES:
            snapshot = before["tables"][name]["snapshot_id"]
            self.spark.sql("CALL lakehouse.system.rollback_to_snapshot('%s', %s)" %
                           (name[len("lakehouse."):], snapshot))
        with self.assertRaisesRegex(check.RealCheckError, "not descended from BEFORE"):
            check.compare_snapshots(self.spark, after, before)
