"""BAT-04 / BAT-05 / BAT-06: Bronze trips job on real Spark 3.5.6 + Iceberg 1.9.2.

Local SparkSession with an Iceberg Hadoop catalog in a temporary directory and
staged input laid out exactly as the downloader writes it (manifest built by
ingestion/trip_history/manifest.py). Needs the Iceberg Spark runtime jar:
BATCH_TEST_JARS=<comma-separated jar paths>, otherwise it is fetched with
spark.jars.packages. See tests/README.md for the command.
"""
import contextlib
import csv
import io
import json
import os
import shutil
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
except ImportError:  # pragma: no cover - pyspark is only in the Spark image
    SparkSession = None

from ingestion.trip_history import manifest as man

if SparkSession is not None:
    from batch.jobs import trips_bronze as job

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2"
TABLE = "lakehouse.bronze.citibike_trips"


def trip(ride, **overrides):
    row = {
        "ride_id": ride,
        "rideable_type": "classic_bike",
        "started_at": "2026-01-01 01:02:03.004",
        "ended_at": "2026-01-01 01:12:03.004",
        "start_station_name": "Main, Street",
        "start_station_id": "",
        "end_station_name": "End",
        "end_station_id": "0001.01",
        "start_lat": "40.1",
        "start_lng": "-73.1",
        "end_lat": "40.2",
        "end_lng": "-73.2",
        "member_casual": "member",
    }
    row.update(overrides)
    return row


def csv_bytes(rows, columns=None):
    columns = columns or man.TRIP_COLUMNS
    out = io.StringIO(newline="")
    w = csv.writer(out, lineterminator="\r\n")
    w.writerow(columns)
    for r in rows:
        w.writerow([r.get(c, "") for c in columns])
    return out.getvalue().encode("utf-8")


SPARK = None
_TMP = None


def setUpModule():
    global SPARK, _TMP
    if SparkSession is None:
        return
    _TMP = tempfile.TemporaryDirectory()
    root = Path(_TMP.name)
    os.environ["SPARK_CONF_DIR"] = str(root / "conf")
    (root / "conf").mkdir()
    builder = (SparkSession.builder.master("local[2]").appName("bat-bronze-tests")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.extensions",
                       "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
               .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
               .config("spark.sql.catalog.lakehouse.type", "hadoop")
               .config("spark.sql.catalog.lakehouse.warehouse", "file://" + str(root / "warehouse")))
    jars = os.environ.get("BATCH_TEST_JARS")
    if jars:
        builder = builder.config("spark.jars", jars)
    else:
        builder = (builder.config("spark.jars.packages", ICEBERG_PACKAGE)
                   .config("spark.jars.ivy", str(root / "ivy")))
    SPARK = builder.getOrCreate()
    SPARK.sparkContext.setLogLevel("ERROR")


def tearDownModule():
    if SPARK is not None:
        SPARK.stop()
        _TMP.cleanup()


@unittest.skipIf(SparkSession is None, "pyspark not installed")
class SparkCase(unittest.TestCase):
    def setUp(self):
        self.spark = SPARK
        self.spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
        self.spark.conf.unset("spark.sql.csv.parser.columnPruning.enabled")
        self.raw = Path(tempfile.mkdtemp(dir=_TMP.name))
        self.raw_root = "file://" + str(self.raw)

    def tearDown(self):
        shutil.rmtree(self.raw, ignore_errors=True)


class BronzeTest(SparkCase):
    # --- fixture layout, as written by ingestion/trip_history/downloader.py ---

    def stage(self, ym, members, status=man.STATUS_READY, **manifest_overrides):
        """Build the archive, inspect it with the real manifest code and lay out staging."""
        work = Path(tempfile.mkdtemp(dir=_TMP.name))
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
        manifest.status = status
        for k, v in manifest_overrides.items():
            setattr(manifest, k, v)
        self.write_manifest(ym, json.loads(manifest.to_json()))
        shutil.rmtree(work)
        return manifest

    def manifest_path(self, ym):
        y, m = ym.split("-")
        return self.raw / f"trip_history/nyc/year={y}/month={m}/manifest.json"

    def write_manifest(self, ym, data):
        p = self.manifest_path(ym)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(data, indent=2))  # multi-line, as TripManifest.to_json() writes it

    def run_bronze(self, *months):
        return job.run_bronze(self.spark, list(months), self.raw_root, "lakehouse", "bronze.citibike_trips")

    def rows(self, ym):
        return sorted((r.asDict() for r in self.spark.table(TABLE).where(F.col("source_month") == ym).collect()),
                      key=lambda r: (r["source_file"], r["ride_id"]))

    def snapshots(self):
        return [(r["snapshot_id"], r["operation"], r["summary"])
                for r in self.spark.sql(f"SELECT * FROM {TABLE}.snapshots ORDER BY committed_at").collect()]

    def data_files(self, ym):
        return sorted(r["file_path"] for r in self.spark.sql(
            f"SELECT file_path FROM {TABLE}.files WHERE partition.source_month = '{ym}'").collect())

    def assert_month_kept(self, ym, before_rows, before_snapshots, failures):
        self.assertIn(ym, failures)
        self.assertEqual(self.rows(ym), before_rows)
        self.assertEqual(self.snapshots(), before_snapshots)

    # --- tests ---

    def test_contract_columns_match_downloader(self):
        self.assertEqual(job.CITI_BIKE_13_COLS, man.TRIP_COLUMNS)
        self.assertEqual(job.EXPECTED_DIALECT, man.CSV_DIALECT)
        self.assertEqual(job.MANIFEST_VERSION, man.MANIFEST_VERSION)

    def test_valid_month_preserves_source_values_and_lineage(self):
        a = [trip("A"), trip("B", start_station_name='Say "Hi", Street', start_station_id="00042")]
        b = [trip("C", start_station_name="Line\nBreak", end_station_id=""),
             trip("D", started_at="2026-03-08 02:30:00", ended_at="2026-11-01 01:30:00.5")]
        manifest = self.stage("2026-01", [("nested/a.csv", csv_bytes(a)), ("b.csv", csv_bytes(b)),
                                          ("__MACOSX/nested/._a.csv", b"\x00meta")])
        self.assertEqual(self.run_bronze("2026-01"), {})
        rows = self.rows("2026-01")
        self.assertEqual([r["ride_id"] for r in rows], ["A", "B", "C", "D"])
        self.assertEqual([r["source_file"] for r in rows], ["a.csv", "a.csv", "b.csv", "b.csv"])
        self.assertEqual({r["source_month"] for r in rows}, {"2026-01"})
        self.assertEqual(len({r["ingested_at"] for r in rows}), 1)
        by_id = {r["ride_id"]: r for r in rows}
        self.assertIsNone(by_id["A"]["start_station_id"])  # empty source value stays NULL
        self.assertEqual(by_id["A"]["end_station_id"], "0001.01")
        self.assertEqual(by_id["B"]["start_station_id"], "00042")  # leading zeros kept
        self.assertEqual(by_id["B"]["start_station_name"], 'Say "Hi", Street')
        self.assertEqual(by_id["A"]["start_station_name"], "Main, Street")
        self.assertEqual(by_id["C"]["start_station_name"], "Line\nBreak")  # one record, not two
        self.assertIsNone(by_id["C"]["end_station_id"])
        self.assertEqual(by_id["A"]["started_at"], "2026-01-01 01:02:03.004")  # exact text
        self.assertEqual(by_id["D"]["started_at"], "2026-03-08 02:30:00")  # DST gap kept verbatim
        self.assertEqual(by_id["D"]["ended_at"], "2026-11-01 01:30:00.5")
        for r in rows:
            src = next(x for x in a + b if x["ride_id"] == r["ride_id"])
            for c in man.TRIP_COLUMNS:
                self.assertEqual(r[c], src[c] if src[c] != "" else None, (r["ride_id"], c))
        schema = self.spark.table(TABLE).schema
        self.assertEqual([(f.name, f.dataType.simpleString()) for f in schema],
                         [(c, "string") for c in job.BRONZE_COLUMNS])
        snaps = self.snapshots()
        self.assertEqual(snaps[-1][2]["citibike.archive-sha256"], manifest.sha256)
        self.assertEqual(snaps[-1][2]["citibike.staging-generation"], manifest.generation)

    def test_rerun_is_idempotent_with_one_commit_per_replacement(self):
        self.stage("2026-01", [("a.csv", csv_bytes([trip("A"), trip("B")]))])
        self.assertEqual(self.run_bronze("2026-01"), {})
        first = self.rows("2026-01")
        n = len(self.snapshots())
        self.assertEqual(self.run_bronze("2026-01"), {})
        again = self.rows("2026-01")
        self.assertEqual([r["ride_id"] for r in again], ["A", "B"])
        self.assertEqual([{k: v for k, v in r.items() if k != "ingested_at"} for r in again],
                         [{k: v for k, v in r.items() if k != "ingested_at"} for r in first])
        snaps = self.snapshots()
        self.assertEqual(len(snaps), n + 1)  # no separate DELETE and APPEND commits
        self.assertEqual(snaps[-1][1], "overwrite")
        self.assertEqual(snaps[-1][2].get("deleted-records"), "2")
        self.assertEqual(snaps[-1][2].get("added-records"), "2")

    def test_replacing_a_month_leaves_other_months_untouched(self):
        self.stage("2026-01", [("a.csv", csv_bytes([trip("A")]))])
        self.stage("2026-02", [("a.csv", csv_bytes([trip("F1"), trip("F2")]))])
        self.assertEqual(self.run_bronze("2026-01", "2026-02"), {})
        feb_rows, feb_files = self.rows("2026-02"), self.data_files("2026-02")
        self.stage("2026-01", [("c.csv", csv_bytes([trip("X"), trip("Y"), trip("Z")]))])  # renamed/removed members
        self.assertEqual(self.run_bronze("2026-01"), {})
        self.assertEqual([r["ride_id"] for r in self.rows("2026-01")], ["X", "Y", "Z"])
        self.assertEqual({r["source_file"] for r in self.rows("2026-01")}, {"c.csv"})
        self.assertEqual(self.rows("2026-02"), feb_rows)
        self.assertEqual(self.data_files("2026-02"), feb_files)  # not even rewritten

    def test_only_manifest_listed_objects_are_read(self):
        manifest = self.stage("2026-01", [("a.csv", csv_bytes([trip("A")]))])
        gen_dir = self.raw / manifest.staging_prefix
        (gen_dir / "stale.csv").write_bytes(csv_bytes([trip("STALE")]))
        (gen_dir.parent / "a.csv").write_bytes(csv_bytes([trip("OLD-LAYOUT")]))
        self.assertEqual(self.run_bronze("2026-01"), {})
        self.assertEqual([r["ride_id"] for r in self.rows("2026-01")], ["A"])

    def _committed_january(self):
        self.stage("2026-01", [("a.csv", csv_bytes([trip("A"), trip("B")]))])
        self.assertEqual(self.run_bronze("2026-01"), {})
        return self.rows("2026-01"), self.snapshots()

    def test_missing_manifest_keeps_the_month(self):
        rows, snaps = self._committed_january()
        self.manifest_path("2026-01").unlink()
        self.assert_month_kept("2026-01", rows, snaps, self.run_bronze("2026-01"))

    def test_missing_manifest_for_a_new_month_writes_nothing(self):
        self.stage("2026-01", [("a.csv", csv_bytes([trip("A")]))])
        failures = self.run_bronze("2026-01", "2026-03")
        self.assertEqual(list(failures), ["2026-03"])
        self.assertIn("no manifest", failures["2026-03"])
        self.assertEqual(self.rows("2026-03"), [])
        self.assertEqual(len(self.rows("2026-01")), 1)

    def test_manifest_not_ready_keeps_the_month(self):
        rows, snaps = self._committed_january()
        self.stage("2026-01", [("a.csv", csv_bytes([trip("NEW")]))], status=man.STATUS_STAGING)
        failures = self.run_bronze("2026-01")
        self.assertIn("status", failures["2026-01"])
        self.assert_month_kept("2026-01", rows, snaps, failures)

    def test_pr41_manifest_is_refused(self):
        rows, snaps = self._committed_january()
        data = json.loads(self.manifest_path("2026-01").read_text())
        data.pop("manifest_version")
        data["status"] = "staged"
        self.write_manifest("2026-01", data)
        self.assert_month_kept("2026-01", rows, snaps, self.run_bronze("2026-01"))

    def test_missing_staged_object_keeps_the_month(self):
        rows, snaps = self._committed_january()
        data = json.loads(self.manifest_path("2026-01").read_text())
        (self.raw / data["csv_members"][0]["staged_key"]).unlink()
        failures = self.run_bronze("2026-01")
        self.assertIn("missing", failures["2026-01"])
        self.assert_month_kept("2026-01", rows, snaps, failures)

    def test_staged_object_of_other_size_keeps_the_month(self):
        rows, snaps = self._committed_january()
        data = json.loads(self.manifest_path("2026-01").read_text())
        (self.raw / data["csv_members"][0]["staged_key"]).write_bytes(csv_bytes([trip("A")]))
        failures = self.run_bronze("2026-01")
        self.assertIn("size", failures["2026-01"])
        self.assert_month_kept("2026-01", rows, snaps, failures)

    def test_same_size_object_with_fewer_records_keeps_the_month(self):
        rows, snaps = self._committed_january()
        data = json.loads(self.manifest_path("2026-01").read_text())
        path = self.raw / data["csv_members"][0]["staged_key"]
        size = path.stat().st_size
        one = csv_bytes([trip("A")])
        padded = csv_bytes([trip("A", start_station_name="P" * (size - len(one) + len('"Main, Street"')))])
        self.assertEqual(len(padded), size)
        path.write_bytes(padded)
        failures = self.run_bronze("2026-01")
        self.assertIn("records read per file", failures["2026-01"])
        self.assert_month_kept("2026-01", rows, snaps, failures)

    def test_same_size_object_with_reordered_header_keeps_the_month(self):
        rows, snaps = self._committed_january()
        data = json.loads(self.manifest_path("2026-01").read_text())
        path = self.raw / data["csv_members"][0]["staged_key"]
        cols = list(man.TRIP_COLUMNS)
        cols[4], cols[6] = cols[6], cols[4]  # start/end_station_name: same length
        before = path.read_bytes()
        swapped = csv_bytes([trip("A"), trip("B")], cols)
        self.assertEqual(len(swapped), len(before))
        path.write_bytes(swapped)
        self.assert_month_kept("2026-01", rows, snaps, self.run_bronze("2026-01"))

    def test_failure_during_the_write_keeps_the_previous_snapshot(self):
        rows, snaps = self._committed_january()
        self.stage("2026-01", [("a.csv", csv_bytes([trip("NEW1"), trip("BOOM"), trip("NEW3")]))])
        real_replace = job.replace_month

        def failing_replace(df, full_table, ym, manifest):
            # A task fails while data files are being written: no commit may happen.
            exploding = df.withColumn(
                "ride_id", F.when(F.col("ride_id") == "BOOM", F.raise_error(F.lit("INJECTED_WRITE_FAILURE")))
                .otherwise(F.col("ride_id")))
            real_replace(exploding, full_table, ym, manifest)

        out = io.StringIO()
        with mock.patch.object(job, "replace_month", side_effect=failing_replace), contextlib.redirect_stdout(out):
            failures = self.run_bronze("2026-01")
        self.assertIn("INJECTED_WRITE_FAILURE", failures["2026-01"])
        self.assertTrue(failures["2026-01"].startswith(job.WRITE_NOT_COMMITTED), failures)
        self.assertIn("current snapshot unchanged, previous Bronze rows unchanged", out.getvalue())
        self.assert_month_kept("2026-01", rows, snaps, failures)
        self.assertEqual(self.run_bronze("2026-01"), {})  # retry after the failure
        self.assertEqual([r["ride_id"] for r in self.rows("2026-01")], ["BOOM", "NEW1", "NEW3"])

    def test_error_after_the_commit_returned_is_reported_as_committed(self):
        """R2: a post-commit check failure must not claim the previous rows were kept."""
        self._committed_january()
        n = len(self.snapshots())
        self.stage("2026-01", [("new.csv", csv_bytes([trip("COMMITTED")]))])
        real_replace, committed = job.replace_month, []
        spark = self.spark

        class Session:  # the post-commit count query fails once the overwrite has returned
            def __getattr__(self, name):
                return getattr(spark, name)

            def table(self, *args):
                if committed:
                    raise RuntimeError("INJECTED_POST_COMMIT_COUNT_UNAVAILABLE")
                return spark.table(*args)

        def replace_then_flag(*args):
            real_replace(*args)
            committed.append(True)

        out = io.StringIO()
        with mock.patch.object(job, "replace_month", side_effect=replace_then_flag), contextlib.redirect_stdout(out):
            failures = job.run_bronze(Session(), ["2026-01"], self.raw_root, "lakehouse", "bronze.citibike_trips")
        self.assertTrue(failures["2026-01"].startswith(job.AFTER_COMMIT), failures)
        self.assertIn("INJECTED_POST_COMMIT_COUNT_UNAVAILABLE", failures["2026-01"])
        self.assertIn("overwrite COMMITTED", out.getvalue())
        self.assertNotIn("previous Bronze rows unchanged", out.getvalue())
        self.assertNotIn("kept", out.getvalue())
        self.assertEqual([r["ride_id"] for r in self.rows("2026-01")], ["COMMITTED"])
        self.assertEqual(len(self.snapshots()), n + 1)
        self.assertEqual(self.snapshots()[-1][1], "overwrite")

    def test_error_raised_after_a_commit_inside_the_write_is_reported_unknown(self):
        """R2: the overwrite raised but a new snapshot exists: commit status is not claimed."""
        self._committed_january()
        self.stage("2026-01", [("new.csv", csv_bytes([trip("NEWER")]))])
        real_replace = job.replace_month

        def commit_then_raise(*args):
            real_replace(*args)
            raise RuntimeError("INJECTED_ERROR_AFTER_COMMIT_INSIDE_WRITE")

        out = io.StringIO()
        with mock.patch.object(job, "replace_month", side_effect=commit_then_raise), contextlib.redirect_stdout(out):
            failures = self.run_bronze("2026-01")
        self.assertTrue(failures["2026-01"].startswith(job.WRITE_COMMIT_UNKNOWN), failures)
        self.assertIn("commit status UNKNOWN", out.getvalue())
        self.assertNotIn("previous Bronze rows unchanged", out.getvalue())
        self.assertEqual([r["ride_id"] for r in self.rows("2026-01")], ["NEWER"])

    def test_month_withdrawn_by_the_downloader_is_refused_and_kept(self):
        """R1: while the downloader replaces the raw ZIP the manifest is 'staging'; Bronze refuses it."""
        rows, snaps = self._committed_january()
        data = json.loads(self.manifest_path("2026-01").read_text())
        ready = man.TripManifest.from_json(json.dumps(data))
        withdrawn = ready.withdrawn("replacing raw archive sha256=aaa... with bbb...")  # what the downloader writes
        self.write_manifest("2026-01", json.loads(withdrawn.to_json()))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            failures = self.run_bronze("2026-01")
        self.assertTrue(failures["2026-01"].startswith(job.BEFORE_WRITE), failures)
        self.assertIn("status is 'staging'", failures["2026-01"])
        self.assertIn("previous Bronze rows unchanged", out.getvalue())
        self.assert_month_kept("2026-01", rows, snaps, failures)

    def test_wrong_partition_spec_is_refused(self):
        self.spark.sql(f"CREATE TABLE {TABLE} ({', '.join(c + ' STRING' for c in job.BRONZE_COLUMNS)}) "
                       f"USING iceberg PARTITIONED BY (truncate(4, source_month))")
        self.stage("2026-01", [("a.csv", csv_bytes([trip("A")]))])
        with self.assertRaisesRegex(RuntimeError, "partition spec"):
            self.run_bronze("2026-01")

    def test_table_created_by_pr41_layout_is_accepted(self):
        df = self.spark.createDataFrame([], job.build_bronze_schema())
        df.writeTo(TABLE).using("iceberg").partitionedBy("source_month").create()
        self.stage("2026-01", [("a.csv", csv_bytes([trip("A")]))])
        self.assertEqual(self.run_bronze("2026-01"), {})


class ReaderTest(SparkCase):
    """The CSV reader itself rejects files that do not match the schema (F4, F6)."""

    def read(self, data):
        p = self.raw / "f.csv"
        p.write_bytes(data)
        df = job.read_month(self.spark, ["file://" + str(p)], "2026-01", "t")
        return df.collect()

    def test_reordered_header_fails(self):
        cols = list(man.TRIP_COLUMNS)
        cols[0], cols[1] = cols[1], cols[0]
        with self.assertRaises(Exception) as ctx:
            self.read(csv_bytes([trip("A")], cols))
        self.assertRegex(str(ctx.exception), "(?i)header|schema")

    def test_missing_column_fails(self):
        with self.assertRaises(Exception):
            self.read(csv_bytes([trip("A")], man.TRIP_COLUMNS[:-1]))

    def test_short_record_fails(self):
        self.spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
        with self.assertRaises(Exception) as ctx:
            self.read(csv_bytes([trip("A")]) + b"B,classic_bike\r\n")
        self.assertRegex(str(ctx.exception), "(?i)malformed|FAILFAST")

    def test_long_record_fails(self):
        self.spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
        with self.assertRaises(Exception):
            self.read(csv_bytes([trip("A")]) + b",".join([b"x"] * 14) + b"\r\n")

    def test_quotes_and_newlines_match_the_manifest_count(self):
        data = csv_bytes([trip("A", start_station_name='a "b"\nc, d'), trip("B")])
        rows = self.read(data)
        self.assertEqual([r["start_station_name"] for r in rows], ['a "b"\nc, d', "Main, Street"])
        p = self.raw / "f.csv"
        self.assertEqual(man.validate_csv(p, "f.csv")[1], len(rows))


class ManifestGateTest(unittest.TestCase):
    """parse_manifest, pure Python."""

    def base(self):
        return {"manifest_version": 2, "status": "ready", "month": "2026-01",
                "csv_dialect": dict(man.CSV_DIALECT), "total_records": 2, "sha256": "s", "generation": "g",
                "csv_members": [{"source_file": "a.csv", "staged_key": "trip_history/staging/2026-01/g/a.csv",
                                 "headers": list(man.TRIP_COLUMNS), "row_count": 2, "size_bytes": 10}]}

    @unittest.skipIf(SparkSession is None, "pyspark not installed")
    def test_gate(self):
        self.assertEqual(job.parse_manifest(json.dumps(self.base()), "2026-01")["total_records"], 2)
        cases = {
            "version": lambda d: d.update(manifest_version=1),
            "status": lambda d: d.update(status="staging"),
            "month": lambda d: d.update(month="2026-02"),
            "dialect": lambda d: d["csv_dialect"].update(multiline_fields=False),
            "no CSV members": lambda d: d.update(csv_members=[]),
            "no records": lambda d: (d["csv_members"][0].update(row_count=0), d.update(total_records=0)),
            "total_records": lambda d: d.update(total_records=3),
            "header": lambda d: d["csv_members"][0].update(headers=man.TRIP_COLUMNS[:12]),
            "staged_key": lambda d: d["csv_members"][0].update(staged_key="trip_history/staging/2026-02/g/a.csv"),
            "staged_key ": lambda d: d["csv_members"][0].update(staged_key="trip_history/staging/2026-01/../x/a.csv"),
            "twice": lambda d: d["csv_members"].append(dict(d["csv_members"][0])),
            "source_file": lambda d: d["csv_members"][0].update(source_file="../a.csv"),
        }
        for what, mutate in cases.items():
            data = self.base()
            mutate(data)
            with self.subTest(what):
                with self.assertRaisesRegex(job.BronzeInputError, what.strip()):
                    job.parse_manifest(json.dumps(data), "2026-01")
        with self.assertRaisesRegex(job.BronzeInputError, "not JSON"):
            job.parse_manifest("{", "2026-01")


if __name__ == "__main__":
    unittest.main()
