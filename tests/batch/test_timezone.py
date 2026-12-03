import unittest

from pyspark.sql import SparkSession, functions as F

from batch.utils.timezone import dst_status, OK, AMBIGUOUS, NONEXISTENT


class DstStatusTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.ui.enabled", "false")
                     .getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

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

    def test_contract_table(self):
        df = self.spark.createDataFrame(self.CASES, "local STRING, expected STRING")
        rows = (df.select(F.to_timestamp("local").alias("ts"), "expected")
                  .select(dst_status(F.col("ts")).alias("got"), "expected")
                  .collect())
        for row in rows:
            with self.subTest(local=row.expected):
                self.assertEqual(row.got, row.expected)

    def test_null_is_null(self):
        df = self.spark.createDataFrame([(None,)], "local STRING")
        got = df.select(dst_status(F.to_timestamp("local")).alias("got")).collect()[0].got
        self.assertIsNone(got)


if __name__ == "__main__":
    unittest.main()
