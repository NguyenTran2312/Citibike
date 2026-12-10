"""The one SparkSession of the Batch test run (tests/batch).

PySpark starts a single JVM per Python process, and only the configuration of the
first session decides which jars that JVM loads. CI runs every module of
tests/batch in one process (unittest discover), so every module must get its
session here: whichever test runs first then starts the JVM with the Iceberg
runtime, and no module depends on the order of the others. Nothing else in
tests/batch may build a SparkSession (test_spark_lifecycle.py checks this).

Iceberg uses a Hadoop catalog `lakehouse` in a temporary directory. The runtime
jar comes from BATCH_TEST_JARS (comma-separated paths) or spark.jars.packages.
The session is stopped and the directory removed when the process exits.
"""
import atexit
import os
import tempfile
from pathlib import Path

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2"

_spark = None
TMP = None  # TemporaryDirectory shared by the test modules (warehouse, fixtures)


def session():
    """The shared session, created on first use with Iceberg and session time zone UTC."""
    global _spark, TMP
    if _spark is not None:
        return _spark
    from pyspark.sql import SparkSession

    TMP = tempfile.TemporaryDirectory()
    root = Path(TMP.name)
    # An empty conf dir: never pick up the image's or the stack's spark-defaults.conf.
    os.environ["SPARK_CONF_DIR"] = str(root / "conf")
    (root / "conf").mkdir()
    builder = (SparkSession.builder.master("local[2]").appName("batch-tests")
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
    _spark = builder.getOrCreate()
    _spark.sparkContext.setLogLevel("ERROR")
    atexit.register(_stop)
    return _spark


def _stop():
    global _spark
    if _spark is not None:
        _spark.stop()
        _spark = None
    if TMP is not None:
        TMP.cleanup()


# Session time zones a result must not depend on (F3): UTC, the source zone, one far away.
SESSION_ZONES = ["UTC", "America/New_York", "Asia/Ho_Chi_Minh"]


class SessionZoneMixin:
    """in_zone(zone, fn): run fn with the session time zone set to zone, then restore it."""

    def in_zone(self, zone, fn):
        conf = self.spark.conf
        before = conf.get("spark.sql.session.timeZone")
        conf.set("spark.sql.session.timeZone", zone)
        try:
            return fn()
        finally:
            conf.set("spark.sql.session.timeZone", before)
