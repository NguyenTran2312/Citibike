"""BAT-01 / BAT-03: 2013 to 2019, whose files have other columns and no ride_id.

Run: PYTHONPATH=. python -m unittest tests.unit.test_trip_legacy -v
"""
import csv
import io
import os
import shutil
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from trip_fixtures import FakeS3, zip_bytes  # noqa: E402

from ingestion.trip_history import downloader as d  # noqa: E402
from ingestion.trip_history import legacy  # noqa: E402
from ingestion.trip_history import manifest as m  # noqa: E402

HEADER = ("tripduration,starttime,stoptime,start station id,start station name,start station latitude,"
          "start station longitude,end station id,end station name,end station latitude,"
          "end station longitude,bikeid,usertype,birth year,gender").split(",")
TITLE_HEADER = ("Trip Duration,Start Time,Stop Time,Start Station ID,Start Station Name,Start Station Latitude,"
                "Start Station Longitude,End Station ID,End Station Name,End Station Latitude,"
                "End Station Longitude,Bike ID,User Type,Birth Year,Gender").split(",")


def old_row(**changes):
    row = dict(zip(HEADER, [
        "695", "2013-06-01 00:00:01", "2013-06-01 00:11:36", "444", "Broadway, W 24 St", "40.7423543",
        "-73.98915076", "434", "9 Ave & W 18 St", "40.74317449", "-74.00366443", "19678", "Subscriber", "1983", "1"]))
    row.update(changes)
    return [row[name] for name in HEADER]


def old_csv(*rows, header=HEADER, quoting=csv.QUOTE_MINIMAL):
    out = io.StringIO(newline="")
    writer = csv.writer(out, lineterminator="\n", quoting=quoting)
    writer.writerow(header)
    writer.writerows(rows)
    return out.getvalue().encode("utf-8")


def converted(row):
    return dict(zip(m.TRIP_COLUMNS, legacy.convert_record(row)))


class ConvertRecordTest(unittest.TestCase):
    def test_values_go_to_the_contract_columns(self):
        trip = converted(old_row())
        self.assertRegex(trip.pop("ride_id"), r"^legacy-[0-9a-f]{32}$")
        self.assertEqual(trip, {
            "rideable_type": "",
            "started_at": "2013-06-01 00:00:01", "ended_at": "2013-06-01 00:11:36",
            "start_station_name": "Broadway, W 24 St", "start_station_id": "444",
            "end_station_name": "9 Ave & W 18 St", "end_station_id": "434",
            "start_lat": "40.7423543", "start_lng": "-73.98915076",
            "end_lat": "40.74317449", "end_lng": "-74.00366443", "member_casual": "member"})

    def test_user_types(self):
        for source, expected in (("Subscriber", "member"), ("Customer", "casual"), ("", ""), ("Other", "Other")):
            self.assertEqual(converted(old_row(usertype=source))["member_casual"], expected)

    def test_times(self):
        for source, expected in (
                ("9/1/2014 00:00:25", "2014-09-01 00:00:25"),
                ("1/1/2015 0:01", "2015-01-01 00:01:00"),
                ("12/31/2015 23:59:59", "2015-12-31 23:59:59"),
                ("2018-01-01 13:50:57.4340", "2018-01-01 13:50:57.4340"),
                ("13/1/2015 0:01", "13/1/2015 0:01"),  # not a date: left for Silver to flag
                ("", "")):
            self.assertEqual(converted(old_row(starttime=source))["started_at"], expected)

    def test_null_markers_and_float_ids(self):
        trip = converted(old_row(**{"start station id": "3162.0", "end station id": "NULL", "end station name": "\\N"}))
        self.assertEqual((trip["start_station_id"], trip["end_station_id"], trip["end_station_name"]), ("3162", "", ""))

    def test_ride_id_depends_on_every_original_value_but_not_on_its_formatting(self):
        base = converted(old_row())["ride_id"]
        self.assertEqual(base, converted(old_row())["ride_id"])
        self.assertEqual(base, converted(old_row(**{"birth year": "1983.0", "starttime": "6/1/2013 0:00:01"}))["ride_id"])
        for name in HEADER:
            self.assertNotEqual(base, converted(old_row(**{name: "9"}))["ride_id"], name)


class LegacyMonthTest(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        self.tmp = tempfile.TemporaryDirectory()
        self.work = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def run_month(self, ym, members, **kwargs):
        shutil.rmtree(self.work / "yearly", ignore_errors=True)  # each call is a new run
        data = zip_bytes(members)
        name = f"{ym[:4]}-citibike-tripdata.zip"

        def fetch(url, dest, expected_size):
            dest.write_bytes(data)
            return len(data)

        listing = {name: d.RemoteObject(name, len(data), "v1", "")}
        return d.process_month(self.s3, "raw", ym, listing, lambda: self.work, fetch=fetch, **kwargs)

    def manifest(self, ym):
        return m.TripManifest.from_json(
            self.s3.data(f"trip_history/nyc/year={ym[:4]}/month={ym[5:]}/manifest.json").decode())

    def staged(self, member):
        return list(csv.DictReader(io.StringIO(self.s3.data(member.staged_key).decode("utf-8"), newline="")))

    def test_month_is_converted_for_staging_and_kept_unchanged_in_raw(self):
        original = old_csv(old_row(), old_row(bikeid="7"), header=TITLE_HEADER)
        other = old_csv(old_row())
        self.assertEqual(self.run_month("2017-01", [
            ("2017/1_January/201701-citibike-tripdata.csv_1.csv", original),
            ("2017/2_February/201702-citibike-tripdata.csv_1.csv", other),
            ("__MACOSX/2017/._201701-citibike-tripdata.csv_1.csv", b"x")]), "staged")
        man = self.manifest("2017-01")
        self.assertEqual((man.archive_name, man.total_records), ("201701-citibike-tripdata.zip", 2))
        self.assertTrue(man.source_url.endswith("/2017-citibike-tripdata.zip"))
        with zipfile.ZipFile(io.BytesIO(self.s3.data(man.raw_key))) as raw:
            self.assertEqual({n: raw.read(n) for n in raw.namelist()},
                             {"2017/1_January/201701-citibike-tripdata.csv_1.csv": original})
        member, = man.csv_members
        self.assertEqual((member.headers, member.source_headers), (m.TRIP_COLUMNS, TITLE_HEADER))
        self.assertEqual(len({trip["ride_id"] for trip in self.staged(member)}), 2)
        self.assertEqual(d.verify_stored_month(self.s3, "raw", man, content=True), [])

    def test_rerun_reuses_and_refresh_gives_the_same_bytes(self):
        members = [("201901-citibike-tripdata_1.csv", old_csv(old_row()))]
        self.run_month("2019-01", members)
        self.assertEqual(self.run_month("2019-01", members), "reused")
        self.assertEqual(self.run_month("2019-01", members, refresh=True), "verified")

    def test_whole_file_is_used_instead_of_its_parts(self):
        self.run_month("2018-04", [
            ("201804-citibike-tripdata_1.csv", old_csv(old_row())),
            ("201804-citibike-tripdata.csv", old_csv(old_row(), old_row(bikeid="7"), quoting=csv.QUOTE_ALL)),
            ("4_April/201804-citibike-tripdata_1.csv", old_csv(old_row())),
            ("4_April/201804-citibike-tripdata_2.csv", old_csv(old_row(bikeid="7")))])
        man = self.manifest("2018-04")
        self.assertEqual([c.source_file for c in man.csv_members], ["201804-citibike-tripdata.csv"])
        self.assertEqual(man.total_records, 2)

    def test_all_parts_are_used_without_a_whole_file(self):
        self.run_month("2019-06", [(f"6_June/201906-citibike-tripdata_{i}.csv", old_csv(old_row(bikeid=str(i))))
                                   for i in (2, 1)])
        self.assertEqual([c.source_file for c in self.manifest("2019-06").csv_members],
                         ["201906-citibike-tripdata_1.csv", "201906-citibike-tripdata_2.csv"])

    def rejects(self, pattern, data, ym="2019-01"):
        with self.assertRaisesRegex(m.ArchiveValidationError, pattern):
            self.run_month(ym, [("201901-citibike-tripdata_1.csv", data)])
        self.assertEqual(self.s3.puts, [])

    def test_invalid_months_are_rejected_before_upload(self):
        self.rejects("no trip CSV for 2019-02", old_csv(old_row()), "2019-02")
        self.rejects("is not the 15 columns", old_csv(old_row(), header=HEADER[::-1]))
        self.rejects("record 1 .* has 14 fields", old_csv(old_row()[:-1]))
        self.rejects("not valid UTF-8", old_csv(old_row()) + b"\xff\n")
        self.rejects("no trip records", old_csv())

    def test_the_old_columns_are_still_refused_from_2020(self):
        month = zip_bytes([("202101-citibike-tripdata_1.csv", old_csv(old_row()))])
        with self.assertRaisesRegex(m.ArchiveValidationError, "does not match the 13 source fields"):
            self.run_month("2021-01", [("202101-citibike-tripdata.zip", month)])


if __name__ == "__main__":
    unittest.main()
