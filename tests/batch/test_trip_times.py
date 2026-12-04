"""BAT-10: local times, DST status and UTC of Trip History rows."""
import unittest

from pyspark.sql import SparkSession

from batch.utils.trip_times import with_local_times


class TripTimesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def run_rows(self, pairs):
        df = self.spark.createDataFrame(pairs, "started_at STRING, ended_at STRING")
        return with_local_times(df).collect()

    def test_winter_time_is_utc_minus_5(self):
        row = self.run_rows([("2026-01-15 10:00:00", "2026-01-15 10:30:00")])[0]
        self.assertEqual(row.started_tz_status, "OK")
        self.assertEqual(str(row.started_at_utc), "2026-01-15 15:00:00")
        self.assertEqual(row.start_hour, 10)
        self.assertEqual(str(row.start_date), "2026-01-15")

    def test_summer_time_is_utc_minus_4(self):
        row = self.run_rows([("2026-03-08 12:00:00", "2026-03-08 12:10:00")])[0]
        self.assertEqual(row.started_tz_status, "OK")
        self.assertEqual(str(row.started_at_utc), "2026-03-08 16:00:00")

    def test_nonexistent_local_time_has_no_utc(self):
        row = self.run_rows([("2026-03-08 02:30:00", "2026-03-08 03:10:00")])[0]
        self.assertEqual(row.started_tz_status, "NONEXISTENT")
        self.assertIsNone(row.started_at_utc)
        self.assertEqual(row.ended_tz_status, "OK")

    def test_ambiguous_local_time_has_no_utc(self):
        row = self.run_rows([("2026-11-01 01:30:00", "2026-11-01 03:00:00")])[0]
        self.assertEqual(row.started_tz_status, "AMBIGUOUS")
        self.assertIsNone(row.started_at_utc)
        self.assertEqual(row.ended_tz_status, "OK")

    def test_unparsable_time_has_null_status(self):
        row = self.run_rows([("not-a-date", "2026-01-15 10:30:00")])[0]
        self.assertIsNone(row.started_tz_status)
        self.assertIsNone(row.started_at_utc)
        self.assertIsNone(row.start_date)


if __name__ == "__main__":
    unittest.main()
