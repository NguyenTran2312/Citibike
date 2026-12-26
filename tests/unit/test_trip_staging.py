"""BAT-02 / BAT-03 / BAT-05: manifest publication, verified reuse, refresh, repair and recovery.

process_month against an in-memory S3 (trip_fixtures.FakeS3); downloads are
served from a dict so each test controls the upstream archive bytes.
Run: PYTHONPATH=. python -m unittest tests.unit.test_trip_staging -v
"""
import hashlib
import io
import json
import os
import sys
import zipfile
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from trip_fixtures import FakeS3, corrupt_member_crc, csv_bytes, trip_row, zip_bytes  # noqa: E402

from ingestion.trip_history import downloader as d  # noqa: E402
from ingestion.trip_history import manifest as m  # noqa: E402

YM = "2026-01"
NAME = "202601-citibike-tripdata.zip"
URL = f"{d.DEFAULT_BASE_URL}/{NAME}"
MANIFEST_KEY = "trip_history/nyc/year=2026/month=01/manifest.json"
RAW_KEY = f"trip_history/nyc/year=2026/month=01/{NAME}"
STAGING = "trip_history/staging/2026-01/"

A = csv_bytes([trip_row("A"), trip_row("B")])
B = csv_bytes([trip_row("C", start_station_name="multi\nline")])
ARCHIVE_1 = zip_bytes([("x/a.csv", A), ("x/b.csv", B)])
ARCHIVE_2 = zip_bytes([("x/a.csv", A), ("new.csv", csv_bytes([trip_row("N")]))])  # b.csv removed, new.csv added


class StagingTestCase(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        self.tmp = tempfile.TemporaryDirectory()
        self.work = Path(self.tmp.name)
        self.upstream = ARCHIVE_1
        self.etag = "v1"
        self.fetches = 0

    def tearDown(self):
        self.tmp.cleanup()

    def fetch(self, url, dest, expected_size):
        self.assertEqual(url, URL)
        self.assertEqual(expected_size, len(self.upstream))  # the listed size
        self.fetches += 1
        dest.write_bytes(self.upstream)
        return len(self.upstream)

    def listing(self):
        return {NAME: d.RemoteObject(NAME, len(self.upstream), self.etag, "2026-11-01T00:00:00Z"),
                "JC-" + NAME: d.RemoteObject("JC-" + NAME, 1, "jc", "")}

    def run_month(self, **kwargs):
        kwargs.setdefault("fetch", self.fetch)
        return d.process_month(self.s3, "raw", YM, self.listing(), lambda: self.work, **kwargs)

    def manifest(self):
        return m.TripManifest.from_json(self.s3.data(MANIFEST_KEY).decode())

    def manifest_statuses(self):
        return [json.loads(body)["status"] for key, body in self.s3.puts if key == MANIFEST_KEY]

    def assert_ready_and_exact(self, expected_files):
        man = self.manifest()
        self.assertEqual(man.status, m.STATUS_READY)
        self.assertEqual(d.verify_stored_month(self.s3, "raw", man, content=True), [])
        self.assertEqual(sorted(c.source_file for c in man.csv_members), sorted(expected_files))
        # The staging prefix holds exactly the manifest inventory.
        self.assertEqual(self.s3.keys(STAGING), sorted(c.staged_key for c in man.csv_members))
        for c in man.csv_members:
            self.assertTrue(c.staged_key.startswith(f"{STAGING}{man.generation}/"))
            self.assertTrue(c.object_etag)
        self.assertEqual(self.s3.data(RAW_KEY), self.upstream)
        self.assertEqual(os.listdir(self.work), [])  # temporary files removed
        return man


class PublicationTest(StagingTestCase):
    def test_first_run_publishes_ready_manifest_last(self):
        self.assertEqual(self.run_month(), "staged")
        man = self.assert_ready_and_exact(["a.csv", "b.csv"])
        self.assertEqual(man.total_records, 3)
        self.assertEqual((man.source_etag, man.source_size), ("v1", len(ARCHIVE_1)))
        self.assertEqual(self.s3.puts[-1][0], MANIFEST_KEY)  # written after every object
        self.assertEqual(self.manifest_statuses(), ["ready"])

    def test_interrupted_first_staging_never_publishes_a_manifest(self):
        self.s3.fail_upload = lambda key: key.endswith("/b.csv")
        with self.assertRaises(ConnectionError):
            self.run_month()
        self.assertNotIn(MANIFEST_KEY, self.s3.keys())
        self.assertNotIn(RAW_KEY, self.s3.keys())
        self.assertEqual(os.listdir(self.work), [])
        self.s3.fail_upload = None
        self.assertEqual(self.run_month(), "staged")
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_invalid_archive_uploads_nothing(self):
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_STORED) as z:
            z.writestr("a.csv", A)
        self.upstream = corrupt_member_crc(out.getvalue(), A)
        with self.assertRaises(m.ArchiveValidationError):
            self.run_month()
        self.assertEqual(self.s3.keys(), [])

    def test_missing_nyc_month_is_an_error_not_jc(self):
        with self.assertRaises(d.MonthUnavailableError):
            d.process_month(self.s3, "raw", "2026-02", self.listing(), lambda: self.work, fetch=self.fetch)
        self.assertEqual(self.fetches, 0)


class ReuseTest(StagingTestCase):
    def setUp(self):
        super().setUp()
        self.run_month()
        self.fetches = 0
        self.s3.puts.clear()

    def test_unchanged_rerun_downloads_and_writes_nothing(self):
        self.assertEqual(self.run_month(), "reused")
        self.assertEqual(self.fetches, 0)
        self.assertEqual(self.s3.puts, [])

    def test_unchanged_rerun_needs_no_work_directory(self):
        self.run_month()

        def no_work_root():
            raise AssertionError("a reused month must not ask for temporary space")

        self.assertEqual(d.process_month(self.s3, "raw", YM, self.listing(), no_work_root, fetch=self.fetch), "reused")

    def test_corrupt_staged_csv_is_detected_and_repaired(self):
        key = self.manifest().csv_members[0].staged_key
        self.s3.put_object("raw", key, b"ride_id\r\ncorrupt\r\n")  # replaced via the S3 API
        self.assertEqual(self.run_month(), "staged")
        self.assertEqual(self.fetches, 1)
        # Readiness was withdrawn before objects of the ready generation were rewritten.
        self.assertEqual(self.manifest_statuses(), ["staging", "ready"])
        self.assertEqual(self.s3.data(key), A)
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_corrupt_raw_archive_is_detected_and_repaired(self):
        self.s3.put_object("raw", RAW_KEY, b"garbage")
        self.assertEqual(self.run_month(), "staged")
        self.assertEqual(self.s3.data(RAW_KEY), ARCHIVE_1)
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_missing_staged_csv_is_restored(self):
        key = self.manifest().csv_members[1].staged_key
        self.s3.delete_objects("raw", {"Objects": [{"Key": key}]})
        self.assertEqual(self.run_month(), "staged")
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_bit_rot_with_same_etag_needs_verify_content(self):
        key = self.manifest().csv_members[0].staged_key
        rotten = bytearray(A)
        rotten[-3] ^= 0x01
        self.s3.rot_in_place(key, bytes(rotten))
        # Default reuse trusts size + ETag (documented limitation)...
        self.assertEqual(self.run_month(), "reused")
        # ...--verify-content reads the object back and rebuilds.
        self.assertEqual(self.run_month(verify_content=True), "staged")
        self.assertEqual(self.s3.data(key), A)
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_refresh_with_identical_bytes_keeps_staging(self):
        self.assertEqual(self.run_month(refresh=True), "verified")
        self.assertEqual(self.fetches, 1)
        self.assertEqual([k for k, _ in self.s3.puts], [MANIFEST_KEY])  # source metadata only
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_upstream_etag_change_with_same_bytes(self):
        self.etag = "v1-reuploaded"
        self.assertEqual(self.run_month(), "verified")
        self.assertEqual(self.manifest().source_etag, "v1-reuploaded")
        self.assertEqual(self.run_month(), "reused")
        self.assertEqual(self.fetches, 1)

    def test_changed_source_with_removed_and_renamed_members(self):
        old = self.manifest()
        self.upstream, self.etag = ARCHIVE_2, "v2"
        self.assertEqual(self.run_month(), "staged")
        new = self.assert_ready_and_exact(["a.csv", "new.csv"])
        self.assertNotEqual(new.generation, old.generation)
        self.assertEqual(new.total_records, 3)
        for c in old.csv_members:  # old generation, including the removed b.csv, is gone
            self.assertNotIn(c.staged_key, self.s3.keys())
        # Readiness is withdrawn only immediately before the fixed raw key is overwritten (R1).
        self.assertEqual(self.manifest_statuses(), ["staging", "ready"])

    def test_failed_refresh_keeps_previous_ready_month(self):
        before = self.s3.data(MANIFEST_KEY)
        self.upstream, self.etag = ARCHIVE_2, "v2"
        self.s3.fail_upload = lambda key: key.endswith("/new.csv")
        with self.assertRaises(ConnectionError):
            self.run_month()
        self.assertEqual(self.s3.data(MANIFEST_KEY), before)
        old = self.manifest()
        self.assertEqual(old.status, m.STATUS_READY)
        self.assertEqual(d.verify_stored_month(self.s3, "raw", old, content=True), [])
        # Raw archive was not replaced either: it is uploaded after the CSVs.
        self.assertEqual(self.s3.data(RAW_KEY), ARCHIVE_1)
        self.s3.fail_upload = None
        self.assertEqual(self.run_month(), "staged")
        self.assert_ready_and_exact(["a.csv", "new.csv"])

    def test_failed_download_keeps_previous_ready_month(self):
        before = dict(self.s3.objects)
        self.etag = "v2"

        def failing_fetch(url, dest, expected_size):
            raise d.TransientDownloadError("short body")

        with self.assertRaises(d.TransientDownloadError):
            self.run_month(fetch=failing_fetch)
        self.assertEqual(self.s3.objects, before)

    def test_invalid_new_archive_keeps_previous_ready_month(self):
        before = dict(self.s3.objects)
        self.upstream, self.etag = zip_bytes([("a.csv", csv_bytes([trip_row()], m.TRIP_COLUMNS[:12]))]), "v2"
        with self.assertRaises(m.ArchiveValidationError):
            self.run_month()
        self.assertEqual(self.s3.objects, before)


class RawPublicationTest(StagingTestCase):
    """R1: a ready manifest never lists a raw ZIP whose bytes disagree with it.

    A changed archive (ARCHIVE_1 -> ARCHIVE_2) is interrupted at each publication
    step; afterwards the stored state must be either the old ready month intact, or
    a non-ready month; the next run must publish the new month, fully verified.
    """

    def setUp(self):
        super().setUp()
        self.run_month()
        self.old = self.manifest()
        self.old_bytes = self.s3.data(MANIFEST_KEY)
        self.s3.puts.clear()
        self.upstream, self.etag = ARCHIVE_2, "v2"

    def fail_manifest_put(self, status):
        real = self.s3.put_object

        def put(Bucket, Key, Body, ContentType=None):
            if Key == MANIFEST_KEY and json.loads(Body)["status"] == status:
                raise ConnectionError(f"injected failure writing the {status} manifest")
            return real(Bucket, Key, Body, ContentType)

        self.s3.put_object = put
        return real

    def assert_old_ready_month_intact(self):
        self.assertEqual(self.s3.data(MANIFEST_KEY), self.old_bytes)
        self.assertEqual(self.manifest().status, m.STATUS_READY)
        self.assertEqual(self.s3.data(RAW_KEY), ARCHIVE_1)
        self.assertEqual(d.verify_stored_month(self.s3, "raw", self.old, content=True), [])

    def assert_not_ready_and_old_csvs_intact(self):
        man = self.manifest()
        self.assertEqual(man.status, m.STATUS_STAGING)
        self.assertEqual(man.sha256, self.old.sha256)
        self.assertIn("replacing raw archive", man.error_message)
        for c in self.old.csv_members:  # previous generation still present and exact
            self.assertEqual(hashlib.sha256(self.s3.data(c.staged_key)).hexdigest(), c.sha256)

    def recover(self):
        self.assertEqual(self.run_month(), "staged")
        return self.assert_new_month_published()

    def assert_new_month_published(self):
        new = self.assert_ready_and_exact(["a.csv", "new.csv"])
        self.assertEqual(new.sha256, hashlib.sha256(ARCHIVE_2).hexdigest())
        self.assertEqual(hashlib.sha256(self.s3.data(RAW_KEY)).hexdigest(), new.sha256)
        return new

    def test_success_withdraws_readiness_only_before_the_raw_upload(self):
        self.assertEqual(self.run_month(), "staged")
        order = [k for k, _ in self.s3.puts]
        statuses = [json.loads(b)["status"] for k, b in self.s3.puts if k == MANIFEST_KEY]
        self.assertEqual(statuses, ["staging", "ready"])
        withdraw, raw = order.index(MANIFEST_KEY), order.index(RAW_KEY)
        new_csvs = [i for i, k in enumerate(order) if k.startswith(STAGING) and k.endswith(".csv")]
        self.assertLess(max(new_csvs), withdraw)  # old month stayed ready while the new generation was staged
        self.assertLess(withdraw, raw)
        self.assertEqual(order[-1], MANIFEST_KEY)
        self.assert_new_month_published()
        self.assertEqual(self.run_month(), "reused")

    def test_failure_before_withdrawal_keeps_old_ready_month(self):
        self.s3.fail_upload = lambda key: key.endswith("/new.csv")
        with self.assertRaises(ConnectionError):
            self.run_month()
        self.assert_old_ready_month_intact()
        self.s3.fail_upload = None
        self.recover()

    def test_failed_withdrawal_does_not_overwrite_the_raw_zip(self):
        real = self.fail_manifest_put(m.STATUS_STAGING)
        with self.assertRaises(ConnectionError):
            self.run_month()
        self.assert_old_ready_month_intact()
        self.s3.put_object = real
        self.recover()

    def test_failure_after_withdrawal_before_raw_replacement(self):
        self.s3.fail_upload = lambda key: key == RAW_KEY
        with self.assertRaises(ConnectionError):
            self.run_month()
        self.assert_not_ready_and_old_csvs_intact()
        self.assertEqual(self.s3.data(RAW_KEY), ARCHIVE_1)
        self.s3.fail_upload = None
        self.recover()

    def test_failure_after_raw_replacement_before_publication(self):
        real = self.fail_manifest_put(m.STATUS_READY)
        with self.assertRaises(ConnectionError):
            self.run_month()
        self.assert_not_ready_and_old_csvs_intact()
        # The raw key now holds the new archive, but no ready manifest claims otherwise.
        self.assertEqual(self.s3.data(RAW_KEY), ARCHIVE_2)
        self.assertNotEqual(self.manifest().status, m.STATUS_READY)
        self.s3.put_object = real
        new = self.recover()
        for c in self.old.csv_members:  # previous generation removed only after publication
            if c.staged_key not in {x.staged_key for x in new.csv_members}:
                self.assertNotIn(c.staged_key, self.s3.keys())

    def test_same_generation_repair_withdraws_once(self):
        self.upstream, self.etag = ARCHIVE_1, "v1"
        self.s3.put_object("raw", RAW_KEY, b"garbage")
        self.s3.puts.clear()
        self.assertEqual(self.run_month(), "staged")
        self.assertEqual(self.manifest_statuses(), ["staging", "ready"])
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_unchanged_month_is_still_reused_without_writes(self):
        self.upstream, self.etag = ARCHIVE_1, "v1"
        self.assertEqual(self.run_month(), "reused")
        self.assertEqual(self.s3.puts, [])


class LegacyStateTest(StagingTestCase):
    def test_pr41_manifest_and_flat_staging_are_replaced(self):
        legacy = {"month": YM, "source_url": URL, "archive_name": NAME, "size_bytes": 1,
                  "sha256": "x", "zip_members": ["a.csv", "old.csv"], "status": "staged",
                  "csv_members": [{"member_name": "old.csv", "headers": [], "row_count": 1}]}
        self.s3.put_object("raw", MANIFEST_KEY, json.dumps(legacy).encode())
        self.s3.put_object("raw", STAGING + "old.csv", b"stale")
        self.s3.put_object("raw", STAGING + "a.csv", b"stale")
        self.assertEqual(self.run_month(), "staged")
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_unreadable_manifest_is_rebuilt(self):
        self.s3.put_object("raw", MANIFEST_KEY, b"{not json")
        self.assertEqual(self.run_month(), "staged")
        self.assert_ready_and_exact(["a.csv", "b.csv"])

    def test_manifest_left_in_staging_state_is_rebuilt(self):
        self.run_month()
        man = self.manifest()
        man.status = m.STATUS_STAGING
        self.s3.put_object("raw", MANIFEST_KEY, man.to_json().encode())
        self.fetches = 0
        self.assertEqual(self.run_month(), "staged")
        self.assertEqual(self.fetches, 1)
        self.assert_ready_and_exact(["a.csv", "b.csv"])


if __name__ == "__main__":
    unittest.main()
