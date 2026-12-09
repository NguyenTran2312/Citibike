"""BAT-10 / F3: local times, DST status and UTC of Trip History rows.

Local columns are TIMESTAMP_NTZ (wall clock), UTC columns TIMESTAMP (instant).
Instants are compared as epoch microseconds, so the Python process time zone
does not matter; every result is checked under several session time zones.
"""
import unittest
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampNTZType, TimestampType

from batch.utils.trip_times import with_local_times
from tests.batch import spark_support
from tests.batch.spark_support import SESSION_ZONES, SessionZoneMixin


def epoch_us(*args):
    return int(datetime(*args, tzinfo=timezone.utc).timestamp() * 1_000_000)


class TripTimesTest(SessionZoneMixin, unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_support.session()

    def run_rows(self, pairs, zone="UTC"):
        df = self.spark.createDataFrame(pairs, "started_at STRING, ended_at STRING")
        out = with_local_times(df).select(
            "*", F.unix_micros("started_at_utc").alias("start_us"), F.unix_micros("ended_at_utc").alias("end_us"))
        return self.in_zone(zone, out.collect)

    def test_column_types(self):
        df = self.spark.createDataFrame([("2026-01-15 10:00:00", "x")], "started_at STRING, ended_at STRING")
        types = {f.name: f.dataType for f in with_local_times(df).schema.fields}
        for prefix in ("started", "ended"):
            self.assertIsInstance(types[f"{prefix}_at_local"], TimestampNTZType)
            self.assertIsInstance(types[f"{prefix}_at_utc"], TimestampType)

    def test_winter_time_is_utc_minus_5(self):
        for zone in SESSION_ZONES:
            with self.subTest(zone=zone):
                row = self.run_rows([("2026-01-15 10:00:00.123", "2026-01-15 10:30:00")], zone)[0]
                self.assertEqual(row.started_tz_status, "OK")
                self.assertEqual(row.started_at_local, datetime(2026, 1, 15, 10, 0, 0, 123000))
                self.assertEqual(row.start_us, epoch_us(2026, 1, 15, 15, 0, 0, 123000))
                self.assertEqual(row.start_hour, 10)
                self.assertEqual(str(row.start_date), "2026-01-15")

    def test_summer_time_is_utc_minus_4(self):
        for zone in SESSION_ZONES:
            with self.subTest(zone=zone):
                row = self.run_rows([("2026-03-08 12:00:00", "2026-03-08 12:10:00")], zone)[0]
                self.assertEqual(row.started_tz_status, "OK")
                self.assertEqual(row.start_us, epoch_us(2026, 3, 8, 16, 0))

    def test_nonexistent_local_time_has_no_utc(self):
        for zone in SESSION_ZONES:
            with self.subTest(zone=zone):
                row = self.run_rows([("2026-03-08 02:30:00", "2026-03-08 03:10:00")], zone)[0]
                self.assertEqual(row.started_tz_status, "NONEXISTENT")
                # The wall clock is kept as written, even though it never happened in New York.
                self.assertEqual(row.started_at_local, datetime(2026, 3, 8, 2, 30))
                self.assertIsNone(row.started_at_utc)
                self.assertEqual(row.ended_tz_status, "OK")
                self.assertEqual(row.end_us, epoch_us(2026, 3, 8, 7, 10))

    def test_ambiguous_local_time_has_no_utc(self):
        for zone in SESSION_ZONES:
            with self.subTest(zone=zone):
                row = self.run_rows([("2026-11-01 01:30:00", "2026-11-01 03:00:00")], zone)[0]
                self.assertEqual(row.started_tz_status, "AMBIGUOUS")
                self.assertEqual(row.started_at_local, datetime(2026, 11, 1, 1, 30))
                self.assertIsNone(row.started_at_utc)
                self.assertEqual(row.ended_tz_status, "OK")
                self.assertEqual(row.end_us, epoch_us(2026, 11, 1, 8, 0))

    def test_unparsable_time_has_null_status(self):
        row = self.run_rows([("not-a-date", "2026-01-15 10:30:00")])[0]
        self.assertIsNone(row.started_at_local)
        self.assertIsNone(row.started_tz_status)
        self.assertIsNone(row.started_at_utc)
        self.assertIsNone(row.start_date)


if __name__ == "__main__":
    unittest.main()
