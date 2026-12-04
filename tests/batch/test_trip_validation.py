"""BAT-11: trip_validity flags for time ordering, rows kept."""
import unittest

from pyspark.sql import SparkSession

from batch.utils.trip_times import with_local_times
from batch.utils.trip_validation import (
    ENDED_BEFORE_STARTED, UNCERTAIN, UNPARSABLE, VALID, trip_validity,
)


class TripValidityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def validity(self, pairs):
        df = self.spark.createDataFrame(pairs, "started_at STRING, ended_at STRING")
        return [r.trip_validity for r in trip_validity(with_local_times(df)).collect()]

    def test_normal_trip_is_ok(self):
        self.assertEqual(self.validity([("2026-01-15 10:00:00", "2026-01-15 10:30:00")]), [VALID])

    def test_equal_times_are_ok(self):
        self.assertEqual(self.validity([("2026-01-15 10:00:00", "2026-01-15 10:00:00")]), [VALID])

    def test_ended_before_started_is_flagged_not_dropped(self):
        self.assertEqual(self.validity([("2026-01-15 10:30:00", "2026-01-15 10:00:00")]),
                         [ENDED_BEFORE_STARTED])

    def test_ambiguous_end_is_uncertain(self):
        self.assertEqual(self.validity([("2026-11-01 00:30:00", "2026-11-01 01:30:00")]),
                         [UNCERTAIN])

    def test_nonexistent_start_is_uncertain(self):
        self.assertEqual(self.validity([("2026-03-08 02:30:00", "2026-03-08 03:30:00")]),
                         [UNCERTAIN])

    def test_unparsable_time_is_flagged(self):
        self.assertEqual(self.validity([("not-a-date", "2026-01-15 10:30:00")]), [UNPARSABLE])


if __name__ == "__main__":
    unittest.main()
