"""Silver trips: local times, DST status and UTC for Trip History rows (BAT-10).

Input: rows with started_at / ended_at as strings (Bronze form), read as New York
wall-clock time. Output adds, for each of start and end:
  <x>_at_local   wall-clock timestamp (TIMESTAMP, session timezone UTC)
  <x>_tz_status  OK | AMBIGUOUS | NONEXISTENT, or NULL when the string does not parse
  <x>_at_utc     instant, only when the status is OK (contracts 1.2: no guessed offsets)
plus start_date and start_hour from the local start time.

Requires the Spark session timezone to be UTC (see spark-defaults.conf and the tests).
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from batch.utils.timezone import NY, OK, dst_status


def _time_columns(df: DataFrame, source: str, prefix: str) -> DataFrame:
    local = F.to_timestamp(F.col(source))
    status = dst_status(local)
    utc = F.when(status == OK, F.to_utc_timestamp(local, NY))
    return (df.withColumn(f"{prefix}_at_local", local)
              .withColumn(f"{prefix}_tz_status", status)
              .withColumn(f"{prefix}_at_utc", utc))


def with_local_times(df: DataFrame) -> DataFrame:
    out = _time_columns(df, "started_at", "started")
    out = _time_columns(out, "ended_at", "ended")
    return (out
            .withColumn("start_date", F.to_date(F.col("started_at_local")))
            .withColumn("start_hour", F.hour(F.col("started_at_local"))))
