"""Read-only guards for the accepted AIR02 Spark 3.5.6 defaults."""
import hashlib
import os
from pathlib import Path

SPARK_DEFAULTS_SHA256 = "ebfb8dc3bdffbe38a09ceba22062f568c554100b58521a9a0b6f68fb39a76232"
OVERRIDES = ("SPARK_LOCAL_DIRS", "SPARK_WORKER_DIR", "SPARK_EXECUTOR_DIRS",
             "SPARK_SUBMIT_OPTS", "SPARK_DAEMON_JAVA_OPTS", "SPARK_WORKER_OPTS",
             "JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS", "JDK_JAVA_OPTIONS")


class RuntimeGuardError(ValueError):
    pass


def preflight(config_root="/opt/spark/conf", environ=None):
    env = os.environ if environ is None else environ
    for key in OVERRIDES:
        if env.get(key):
            raise RuntimeGuardError("unsupported Spark runtime override: " + key)
    for key, allowed in (("TMP_DIR", "/tmp"), ("TMPDIR", "/tmp"),
                         ("SPARK_CONF_DIR", "/opt/spark/conf"), ("SPARK_HOME", "/opt/spark")):
        if env.get(key) not in (None, "", allowed):
            raise RuntimeGuardError("unsupported Spark default path: " + key)
    if env.get("TRIP_RAW_ROOT") not in (None, "", "s3a://raw") or env.get("RAW_BUCKET") not in (None, "", "raw"):
        raise RuntimeGuardError("custom raw bucket scope is unsupported")
    config = Path(config_root)
    if (config / "spark-env.sh").exists() or (config / "spark-env.sh").is_symlink():
        raise RuntimeGuardError("custom spark-env.sh is unsupported")
    with (config / "spark-defaults.conf").open("rb") as stream:
        data = stream.read(65537)
    if len(data) > 65536 or hashlib.sha256(data).hexdigest() != SPARK_DEFAULTS_SHA256:
        raise RuntimeGuardError("mounted Spark defaults differ from accepted configuration")
    directory = Path("/tmp")
    if directory.resolve() != directory or not directory.is_dir() or not os.access(
            str(directory), os.R_OK | os.W_OK | os.X_OK):
        raise RuntimeGuardError("driver default temporary directory is not writable/searchable")
    return {"config_sha256": SPARK_DEFAULTS_SHA256, "temporary_root": "/tmp"}


def guard_spark(spark, config_root="/opt/spark/conf", environ=None):
    proof = preflight(config_root, environ)
    conf = spark.sparkContext.getConf()
    if conf.get("spark.local.dir", "/tmp") != "/tmp":
        raise RuntimeGuardError("effective spark.local.dir is not the admitted default")
    jvm = spark.sparkContext._jvm
    if str(jvm.java.lang.System.getProperty("java.io.tmpdir")).rstrip("/") != "/tmp":
        raise RuntimeGuardError("effective Java temporary directory is unsupported")
    # Inspect the actual driver block manager, rather than trusting SparkConf:
    # standalone environment overrides can take precedence over spark.local.dir.
    directories = jvm.org.apache.spark.SparkEnv.get().blockManager().diskBlockManager().localDirs()
    if len(directories) == 0:
        raise RuntimeGuardError("actual Spark block-manager directories are unknown")
    actual = []
    for item in directories:
        directory = Path(str(item.getCanonicalPath()))
        if (not str(directory).startswith("/tmp/") or not directory.is_dir()
                or directory.stat().st_dev != Path("/tmp").stat().st_dev
                or not os.access(str(directory), os.R_OK | os.W_OK | os.X_OK)):
            raise RuntimeGuardError("actual Spark block-manager backing/path is unsupported")
        actual.append(str(directory))
    proof["block_manager_directories"] = actual
    return proof
