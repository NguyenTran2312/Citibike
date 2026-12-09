"""contracts 1.2: DST status of New York wall-clock times, independent of the session time zone."""
import unittest
from datetime import datetime, timezone

from pyspark.sql import functions as F

from batch.utils.timezone import AMBIGUOUS, NONEXISTENT, OK, dst_status, ny_instant
from tests.batch import spark_support
from tests.batch.spark_support import SESSION_ZONES, SessionZoneMixin



class DstStatusTest(SessionZoneMixin, unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_support.session()

    CASES = [
        ("2026-01-01 01:02:03.004", OK),
        ("2026-03-08 01:59:59", OK),
        ("2026-03-08 02:00:00", NONEXISTENT),
        ("2026-03-08 02:59:59.999", NONEXISTENT),
        ("2026-03-08 03:00:00", OK),
        ("2026-11-01 00:59:59", OK),
        ("2026-11-01 01:00:00", AMBIGUOUS),
        ("2026-11-01 01:59:59", AMBIGUOUS),
        ("2026-11-01 02:00:00", OK),
    ]

    def statuses(self):
        df = self.spark.createDataFrame(self.CASES, "local STRING, expected STRING")
        return (df.select(dst_status(F.to_timestamp_ntz("local")).alias("got"), "local", "expected")
                  .collect())

    def test_contract_table_in_every_session_zone(self):
        for zone in SESSION_ZONES:
            for row in self.in_zone(zone, self.statuses):
                with self.subTest(zone=zone, local=row.local):
                    self.assertEqual(row.got, row.expected)

    def test_null_has_no_status(self):
        row = self.spark.range(1).select(dst_status(F.lit(None).cast("timestamp_ntz")).alias("s")).first()
        self.assertIsNone(row.s)

    def test_instant_of_certain_times_in_every_session_zone(self):
        cases = [("2026-01-15 10:00:00.250", datetime(2026, 1, 15, 15, 0, 0, 250000, timezone.utc)),
                 ("2026-07-04 23:30:00", datetime(2026, 7, 5, 3, 30, tzinfo=timezone.utc))]
        df = self.spark.createDataFrame([(c[0],) for c in cases], "local STRING")
        query = lambda: [r.us for r in df.select(  # noqa: E731
            F.unix_micros(ny_instant(F.to_timestamp_ntz("local"))).alias("us")).collect()]
        expected = [int(c[1].timestamp() * 1_000_000) for c in cases]
        for zone in SESSION_ZONES:
            with self.subTest(zone=zone):
                self.assertEqual(self.in_zone(zone, query), expected)


if __name__ == "__main__":
    unittest.main()
