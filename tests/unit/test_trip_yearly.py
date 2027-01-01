"""BAT-01 / BAT-03: months that the source publishes inside a yearly archive (2020 to 2023).

Run: PYTHONPATH=. python -m unittest tests.unit.test_trip_yearly -v
"""
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from trip_fixtures import FakeS3, corrupt_member_crc, csv_bytes, trip_row, zip_bytes  # noqa: E402

from ingestion.trip_history import downloader as d  # noqa: E402
from ingestion.trip_history import manifest as m  # noqa: E402

YEARLY = "2021-citibike-tripdata.zip"
MONTH_1 = zip_bytes([("202101-citibike-tripdata_1.csv", csv_bytes([trip_row("A"), trip_row("B")]))])
MONTH_2 = zip_bytes([("202102-citibike-tripdata_1.csv", csv_bytes([trip_row("C")]))])


def yearly_zip(*members):
    return zip_bytes([(f"2021-citibike-tripdata/{name}", data) for name, data in members])


BOTH = yearly_zip(("202101-citibike-tripdata.zip", MONTH_1), ("202102-citibike-tripdata.zip", MONTH_2),
                  (".DS_Store", b"x"))


class YearlyArchiveTest(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        self.tmp = tempfile.TemporaryDirectory()
        self.work = Path(self.tmp.name)
        self.upstream = {YEARLY: BOTH}
        self.etag = "v1"
        self.fetched = []

    def tearDown(self):
        self.tmp.cleanup()

    def fetch(self, url, dest, expected_size):
        name = url.rsplit("/", 1)[1]
        self.assertEqual(expected_size, len(self.upstream[name]))
        self.fetched.append(name)
        dest.write_bytes(self.upstream[name])
        return len(self.upstream[name])

    def run_month(self, ym, **kwargs):
        listing = {name: d.RemoteObject(name, len(data), self.etag, "") for name, data in self.upstream.items()}
        return d.process_month(self.s3, "raw", ym, listing, lambda: self.work, fetch=self.fetch, **kwargs)

    def manifest(self, ym):
        year, month = ym.split("-")
        return m.TripManifest.from_json(
            self.s3.data(f"trip_history/nyc/year={year}/month={month}/manifest.json").decode())

    def test_month_is_staged_like_a_monthly_archive(self):
        self.assertEqual(self.run_month("2021-01"), "staged")
        man = self.manifest("2021-01")
        self.assertEqual((man.status, man.total_records), (m.STATUS_READY, 2))
        self.assertEqual(man.archive_name, "202101-citibike-tripdata.zip")
        self.assertEqual(self.s3.data(man.raw_key), MONTH_1)  # the month's ZIP, not the year's
        self.assertTrue(man.source_url.endswith("/" + YEARLY))
        self.assertEqual((man.source_etag, man.source_size), ("v1", len(BOTH)))
        self.assertEqual(d.verify_stored_month(self.s3, "raw", man, content=True), [])

    def test_a_year_is_downloaded_once_and_reused_months_are_not(self):
        self.run_month("2021-01")
        self.run_month("2021-02")
        self.assertEqual(self.fetched, [YEARLY])
        self.assertEqual(self.manifest("2021-02").total_records, 1)
        self.assertEqual(self.run_month("2021-01"), "reused")
        self.assertEqual(self.fetched, [YEARLY])

    def test_only_one_yearly_archive_is_kept_on_disk(self):
        name = "2022-citibike-tripdata.zip"
        self.upstream[name] = zip_bytes([("202201-citibike-tripdata.zip", MONTH_1)])
        self.run_month("2021-01")
        self.run_month("2022-01")
        self.assertEqual([p.name for p in self.work.rglob("*") if p.is_file()], [name])

    def test_changed_yearly_archive_with_the_same_month_only_updates_the_source(self):
        self.run_month("2021-01")
        self.etag = "v2"
        with tempfile.TemporaryDirectory() as tmp:  # a later run has a new temporary directory
            self.work = Path(tmp)
            self.assertEqual(self.run_month("2021-01"), "verified")
        self.assertEqual(self.manifest("2021-01").source_etag, "v2")

    def test_monthly_archive_is_preferred(self):
        self.upstream["202101-citibike-tripdata.zip"] = MONTH_1
        self.run_month("2021-01")
        self.assertEqual(self.fetched, ["202101-citibike-tripdata.zip"])

    def rejects(self, pattern, ym="2021-01"):
        with self.assertRaisesRegex(m.ArchiveValidationError, pattern):
            self.run_month(ym)
        self.assertEqual(self.s3.puts, [])

    def test_month_missing_from_the_year(self):
        self.rejects("0 members named 202103", "2021-03")

    def test_month_present_twice(self):
        self.upstream[YEARLY] = yearly_zip(("202101-citibike-tripdata.zip", MONTH_1),
                                           ("copy/202101-citibike-tripdata.zip", MONTH_1))
        self.rejects("2 members named 202101")

    def test_invalid_yearly_zip(self):
        self.upstream[YEARLY] = b"not a zip"
        self.rejects("invalid ZIP")

    def test_corrupt_month_inside_the_year(self):
        self.upstream[YEARLY] = yearly_zip(
            ("202101-citibike-tripdata.zip", corrupt_member_crc(MONTH_1, b"PK\x05\x06")))
        self.rejects("invalid ZIP")


if __name__ == "__main__":
    unittest.main()
