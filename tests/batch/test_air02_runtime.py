"""Real shared Spark checks for the AIR02 read-only driver guard."""
import shutil
import tempfile
import unittest
from pathlib import Path

from infra.airflow.jobs import air02_runtime as runtime
from tests.batch import spark_support


class RuntimeGuardTests(unittest.TestCase):
    def setUp(self):
        self.spark = spark_support.session()
        self.directory = tempfile.TemporaryDirectory(dir=spark_support.TMP.name)
        self.config = Path(self.directory.name)
        source = Path(__file__).parents[2] / "infra/spark/spark-defaults.conf"
        shutil.copyfile(source, self.config / "spark-defaults.conf")

    def tearDown(self):
        self.directory.cleanup()

    def test_actual_shared_driver_block_manager_uses_admitted_backing(self):
        proof = runtime.guard_spark(self.spark, self.config, environ={})
        self.assertEqual(proof["temporary_root"], "/tmp")
        self.assertTrue(proof["block_manager_directories"])

    def test_drift_and_custom_paths_fail_before_business_work(self):
        for environment in ({"SPARK_LOCAL_DIRS": "/other"}, {"TMP_DIR": "/other"},
                            {"JAVA_TOOL_OPTIONS": "-Djava.io.tmpdir=/other"}):
            with self.assertRaises(runtime.RuntimeGuardError):
                runtime.guard_spark(self.spark, self.config, environment)
        (self.config / "spark-defaults.conf").write_bytes(b"spark.local.dir /other\n")
        with self.assertRaises(runtime.RuntimeGuardError):
            runtime.guard_spark(self.spark, self.config, {})
