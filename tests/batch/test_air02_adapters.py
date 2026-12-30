"""AIR02 adapters against real Spark/Iceberg; fault injection surrounds real commits."""
import contextlib
import io
import json
import unittest
import uuid
from unittest import mock

from batch.jobs import trips_bronze as bronze
from batch.jobs import trips_silver as silver
from infra.airflow.jobs import air02_batch as adapter
from infra.airflow.jobs.air02_batch import _snapshot_id
from tests.batch.test_trips_silver import SilverCase
from tests.batch.silver_fixtures import MARCH, NOVEMBER, FULL_AUDIT, FULL_SILVER_IDS

# Exercise AIR02's supported range while retaining the accepted fixture and oracle.
OCTOBER = [(name.replace("nov", "oct"), data.replace(b"2026-11", b"2026-10"))
           for name, data in NOVEMBER]


class Air02AdapterTest(SilverCase):
    def receipt(self, month="2026-03"):
        return adapter.bronze_receipt(
            self.spark, month, self.raw_root, "air02-test-job", str(uuid.uuid4()))

    def observe(self):
        return adapter._observe_bronze(self.spark)

    def test_first_existing_and_same_input_overwrite(self):
        manifest = self.stage("2026-03", MARCH)
        first = self.receipt()
        self.assertEqual(first["receipt_version"], 2)
        self.assertEqual(first["table"], silver.BRONZE)
        self.assertEqual(first["ref"], "main")
        self.assertIsNone(first["before_snapshot_id"])
        self.assertIsNone(first["parent_snapshot_id"])
        self.assertEqual(first["archive_sha256"], manifest.sha256)
        self.assertEqual(first["staging_generation"], manifest.generation)
        self.assertEqual(first["operation"], "overwrite")
        uuid.UUID(first["table_uuid"])
        self.assertEqual(first["job_id"], "air02-test-job")
        uuid.UUID(first["execution_id"])
        self.assertTrue(first["snapshot_id"].isdigit())
        original = self.spark.table(silver.BRONZE).drop("ingested_at")
        second = self.receipt()
        self.assertEqual(second["before_snapshot_id"], first["snapshot_id"])
        self.assertEqual(second["parent_snapshot_id"], first["snapshot_id"])
        self.assertEqual(second["table_uuid"], first["table_uuid"])
        self.assertNotEqual(second["snapshot_id"], first["snapshot_id"])
        current = self.spark.table(silver.BRONZE).drop("ingested_at")
        self.assertEqual(original.exceptAll(current).count(), 0)
        self.assertEqual(current.exceptAll(original).count(), 0)
        self.stage("2026-10", OCTOBER)
        third = self.receipt("2026-10")
        self.assertEqual(third["parent_snapshot_id"], second["snapshot_id"])
        self.assertEqual(self.spark.table(silver.BRONZE).where("source_month = '2026-03'").count(),
                         manifest.total_records)

    def test_bound_silver_reuses_business_oracles_in_scope(self):
        self.stage("2026-03", MARCH)
        self.receipt()
        self.stage("2026-10", OCTOBER)
        latest = self.receipt("2026-10")
        stats = adapter.run_bound_silver(self.spark, self.raw_root, latest["snapshot_id"])
        self.assertEqual(str(stats["bronze_snapshot_id"]), latest["snapshot_id"])
        expected = sorted((ride, month.replace("2026-11", "2026-10"),
                           name.replace("nov", "oct"), row, fields)
                          for ride, month, name, row, fields in FULL_AUDIT)
        self.assertEqual(self.audit(), expected)
        self.assertEqual(sorted(r.ride_id for r in self.spark.table(silver.SILVER).collect()),
                         FULL_SILVER_IDS)

    def test_wrong_or_unknown_expected_refuses_before_both_publications(self):
        self.stage("2026-03", MARCH)
        first = self.receipt()
        adapter.run_bound_silver(self.spark, self.raw_root, first["snapshot_id"])
        before = silver.publication_state(self.spark)
        self.receipt()
        for expected in (first["snapshot_id"], "", "-1", "unknown"):
            with self.subTest(expected=expected):
                with mock.patch.object(silver, "run_silver", wraps=silver.run_silver) as publish:
                    with self.assertRaises((ValueError, RuntimeError)):
                        adapter.run_bound_silver(self.spark, self.raw_root, expected)
                    publish.assert_not_called()
                self.assertEqual(silver.publication_state(self.spark), before)
        with mock.patch.object(adapter, "_observe_bronze", side_effect=RuntimeError("unknown")):
            with mock.patch.object(silver, "run_silver") as publish:
                with self.assertRaises(RuntimeError):
                    adapter.run_bound_silver(self.spark, self.raw_root, first["snapshot_id"])
                publish.assert_not_called()
        self.assertEqual(silver.publication_state(self.spark), before)

    def test_noop_old_snapshot_with_same_source_cannot_make_receipt(self):
        self.stage("2026-03", MARCH)
        self.receipt()
        with mock.patch.object(bronze, "run_bronze", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "new snapshot"):
                self.receipt()

    def test_two_real_commits_fail_single_edge_proof(self):
        self.stage("2026-03", MARCH)
        self.receipt()
        real_run = bronze.run_bronze
        def two_commits(*args, **kwargs):
            self.assertEqual(real_run(*args, **kwargs), {})
            return real_run(*args, **kwargs)
        with mock.patch.object(bronze, "run_bronze", side_effect=two_commits):
            with self.assertRaisesRegex(RuntimeError, "edge proof failed"):
                self.receipt()

    def test_silver_must_report_the_expected_pinned_input(self):
        self.stage("2026-03", MARCH)
        receipt = self.receipt()
        real_run = silver.run_silver
        def wrong_stats(*args, **kwargs):
            stats = real_run(*args, **kwargs)
            stats["bronze_snapshot_id"] = int(receipt["snapshot_id"]) + 1
            return stats
        with mock.patch.object(silver, "run_silver", side_effect=wrong_stats):
            with self.assertRaisesRegex(RuntimeError, "publication is unverified"):
                adapter.run_bound_silver(self.spark, self.raw_root, receipt["snapshot_id"])

    def test_metadata_proof_rejects_wrong_parent_ref_table_operation_and_identity(self):
        self.stage("2026-03", MARCH)
        self.receipt()
        # Every attempted run really commits. Only its post-commit observation is corrupted.
        original = adapter._observe_bronze
        mutations = [
            {"parent_snapshot_id": None}, {"ref": "other"},
            {"table_uuid": str(uuid.uuid4())}, {"operation": "append"},
            {"main_snapshot_id": "1"}, {"archive_sha256": "b" * 64},
            {"staging_generation": "wrong"}, {"month": "2026-10"},
        ]
        for mutation in mutations:
            calls = []
            def observe(spark):
                result = original(spark)
                calls.append(result)
                if len(calls) == 2:
                    result.update(mutation)
                return result
            with self.subTest(mutation=mutation):
                with mock.patch.object(adapter, "_observe_bronze", side_effect=observe):
                    with self.assertRaises(RuntimeError):
                        self.receipt()

    def run_main(self):
        output = io.StringIO()
        env = {"TRIP_START_MONTH": "2026-03", "TRIP_END_MONTH": "2026-03",
               "TRIP_RAW_ROOT": self.raw_root, "CITIBIKE_JOB_ID": "air02-test-job",
               "AIR02_EXECUTION_ID": str(uuid.uuid4())}
        with mock.patch.dict(adapter.os.environ, env):
            with mock.patch.object(bronze, "create_spark_session", return_value=self.spark):
                # Keep the shared real JVM alive, but assert adapter stop ordering.
                stopped_output = []
                with mock.patch.object(self.spark, "stop",
                                       side_effect=lambda: stopped_output.append(output.getvalue())) as stop:
                    with contextlib.redirect_stdout(output):
                        code = adapter.main(["bronze"])
                    stop.assert_called_once_with()
                    self.assertEqual(stopped_output, [output.getvalue()])
        return code, output.getvalue()

    def test_main_one_receipt_before_stop_and_failure_emits_none(self):
        self.stage("2026-03", MARCH)
        events = []
        real_receipt = adapter.bronze_receipt
        def capture(*args):
            result = real_receipt(*args)
            events.append("proof")
            return result
        with mock.patch.object(adapter, "bronze_receipt", side_effect=capture):
            code, output = self.run_main()
        self.assertEqual(code, 0)
        receipts = [line for line in output.splitlines()
                    if line.startswith("AIR02_BRONZE_RECEIPT ")]
        self.assertEqual(len(receipts), 1)
        self.assertEqual(json.loads(receipts[0].split(" ", 1)[1])["receipt_version"], 2)
        self.assertEqual(events, ["proof"])
        # Returned failures, raised/unknown commit, and unreadable post-commit metadata.
        for outcome in ({"2026-03": "before commit"}, {"2026-03": "commit unknown"},
                        {"2026-03": "after commit"}):
            with mock.patch.object(bronze, "run_bronze", return_value=outcome):
                code, output = self.run_main()
            self.assertEqual(code, 1)
            self.assertNotIn("AIR02_BRONZE_RECEIPT ", output)
        real_run = bronze.run_bronze
        def commit_then_fail(*args, **kwargs):
            self.assertEqual(real_run(*args, **kwargs), {})
            raise RuntimeError("lost acknowledgement after real commit")
        before = self.observe()["snapshot_id"]
        with mock.patch.object(bronze, "run_bronze", side_effect=commit_then_fail):
            code, output = self.run_main()
        self.assertEqual(code, 1)
        self.assertNotIn("AIR02_BRONZE_RECEIPT ", output)
        self.assertNotEqual(self.observe()["snapshot_id"], before)
        original = adapter._observe_bronze
        observations = []
        def unknown_after_commit(spark):
            observations.append(True)
            if len(observations) == 2:
                raise RuntimeError("metadata unavailable after real commit")
            return original(spark)
        with mock.patch.object(adapter, "_observe_bronze", side_effect=unknown_after_commit):
            code, output = self.run_main()
        self.assertEqual(code, 1)
        self.assertNotIn("AIR02_BRONZE_RECEIPT ", output)

    def test_month_scope(self):
        for number in range(1, 13):
            self.assertEqual(adapter._month("2026-%02d" % number), "2026-%02d" % number)
        for value in (None, "2025-12", "2026-00", "2026-13", "2027-01", "2026-1", "2026-11\n"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                adapter._month(value)

    def test_silver_main_ignores_inherited_bronze_month_range(self):
        self.stage("2026-03", MARCH)
        receipt = self.receipt()
        output = io.StringIO()
        env = {"TRIP_START_MONTH": "2026-01", "TRIP_END_MONTH": "2026-10",
               "TRIP_RAW_ROOT": self.raw_root, "AIR02_EXPECTED_BRONZE_ID": receipt["snapshot_id"]}
        with mock.patch.dict(adapter.os.environ, env):
            with mock.patch.object(bronze, "create_spark_session", return_value=self.spark):
                with mock.patch.object(self.spark, "stop") as stop:
                    with contextlib.redirect_stdout(output):
                        code = adapter.main(["silver"])
                    self.assertEqual(code, 0, output.getvalue())
                    stop.assert_called_once_with()
        self.assertIn("OK: ", output.getvalue())
        self.assertEqual(silver.publication_state(self.spark)["state"], "COMPLETE")

    def test_empty_manifest_fails_closed(self):
        self.stage("2026-03", MARCH)
        target = self.raw / "trip_history/nyc/year=2026/month=03/manifest.json"
        data = json.loads(target.read_text())
        data["total_records"] = 0
        for member in data["csv_members"]:
            member["row_count"] = 0
        target.write_text(json.dumps(data))
        with self.assertRaisesRegex(bronze.BronzeInputError, "no records"):
            self.receipt()
        self.assertIsNone(self.observe()["snapshot_id"])


class SnapshotIdContractTest(unittest.TestCase):
    """Adapter boundary parsing requires no SparkSession or catalog."""

    def test_signed64_boundaries_and_legacy_integer_precision(self):
        for number in (0, 1, 9007199254740993, 9223372036854775807):
            for value in (number, str(number)):
                for nullable in (False, True):
                    with self.subTest(value=value, nullable=nullable):
                        self.assertEqual(_snapshot_id(value, nullable=nullable), str(number))

    def test_out_of_range_values_rejected_even_when_nullable(self):
        for value in (9223372036854775808, "9223372036854775808",
                      10 ** 100, "9" * 100, -2, "-2", -9223372036854775808):
            for nullable in (False, True):
                with self.subTest(value=value, nullable=nullable), self.assertRaises(ValueError):
                    _snapshot_id(value, nullable=nullable)

    def test_boolean_float_and_string_coercion_are_forbidden(self):
        from decimal import Decimal

        class LooksLikeSnapshot:
            def __init__(self, text):
                self.text = text

            def __str__(self):
                return self.text

        class SnapshotText(str):
            pass

        class SnapshotInteger(int):
            pass

        for value in (True, False, 0.0, 1.0, -1.0, float("nan"), float("inf"),
                      Decimal("1"), Decimal("-1"), LooksLikeSnapshot("1"),
                      LooksLikeSnapshot("-1"), SnapshotText("1"), SnapshotInteger(1)):
            for nullable in (False, True):
                with self.subTest(value=repr(value), nullable=nullable), self.assertRaises(ValueError):
                    _snapshot_id(value, nullable=nullable)

    def test_only_canonical_ascii_decimal_strings_are_accepted(self):
        for value in ("", "00", "01", "-01", "+0", "+1", " 1", "1 ", "1\n",
                      "١", "１", "1.0", "1e2", "null"):
            for nullable in (False, True):
                with self.subTest(value=value, nullable=nullable), self.assertRaises(ValueError):
                    _snapshot_id(value, nullable=nullable)

    def test_absent_sentinel_is_normalized_only_at_nullable_boundary(self):
        for value in (None, -1, "-1"):
            with self.subTest(value=value):
                self.assertIsNone(_snapshot_id(value, nullable=True))
                with self.assertRaises(ValueError):
                    _snapshot_id(value)


if __name__ == "__main__":
    unittest.main()
