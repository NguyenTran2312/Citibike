"""AIR-01 Spark probe: a long Spark application, to check that stopping the launcher's
container also ends the application on the standalone master.

Submitted like the Batch jobs (spark-submit client mode, service air01-spark-probe). The
application name starts with citibike-trips-, the prefix the launcher treats as Batch.
"""
import time

from pyspark.sql import SparkSession


def slow(x):
    time.sleep(1)
    return x


spark = SparkSession.builder.appName("citibike-trips-air01-probe").getOrCreate()
print(f"AIR01_SPARK_PROBE started app_id={spark.sparkContext.applicationId}", flush=True)
try:
    total = spark.sparkContext.parallelize(range(600), 1).map(slow).count()
    print(f"AIR01_SPARK_PROBE finished count={total}", flush=True)
finally:
    spark.stop()
