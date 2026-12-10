"""F4: the Batch tests share one SparkSession that has Iceberg, whatever runs first.

CI runs `unittest discover tests/batch` in one process. PySpark starts one JVM per
process, configured by the first session, so a module that built its own session
without the Iceberg runtime made every later Iceberg test fail. All modules get
their session from tests/batch/spark_support.py; this test keeps it that way.
"""
import re
import unittest
from pathlib import Path

from tests.batch import spark_support

HERE = Path(__file__).resolve().parent
BUILDS_SESSION = re.compile(r"SparkSession\s*\.\s*builder|\.getOrCreate\(|\bSparkContext\(")


class SparkLifecycleTest(unittest.TestCase):
    def test_no_module_builds_its_own_session(self):
        offenders = [p.name for p in sorted(HERE.glob("*.py"))
                     if p.name not in ("spark_support.py", Path(__file__).name)
                     and BUILDS_SESSION.search(p.read_text(encoding="utf-8"))]
        self.assertEqual(offenders, [])

    def test_shared_session_has_iceberg(self):
        spark = spark_support.session()
        self.assertIs(spark_support.session(), spark)
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.lifecycle_check")
        spark.sql("CREATE TABLE IF NOT EXISTS lakehouse.lifecycle_check.t (x INT) USING iceberg")
        spark.sql("DROP TABLE lakehouse.lifecycle_check.t")


if __name__ == "__main__":
    unittest.main()
