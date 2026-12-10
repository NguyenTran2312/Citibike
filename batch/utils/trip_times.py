"""Silver trips: local times, DST status and UTC for Trip History rows (BAT-10).

Input: rows with started_at / ended_at as strings (Bronze form), read as New York
wall-clock time. Output adds, for each of start and end:
  <x>_at_local   TIMESTAMP_NTZ (Iceberg `timestamp`): the wall clock exactly as in the source
  <x>_tz_status  OK | AMBIGUOUS | NONEXISTENT, or NULL when the string does not parse
  <x>_at_utc     TIMESTAMP (Iceberg `timestamptz`): the instant, only when the status is OK
                 (contracts 1.2: no guessed offsets)
plus start_date and start_hour from the local start time.

Independent of the Spark session time zone. An unparsable string becomes NULL,
which needs spark.sql.ansi.enabled=false (the job sets it).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from batch.utils.timezone import OK, dst_status, ny_instant


def _time_columns(df: DataFrame, source: str, prefix: str) -> DataFrame:
    local = F.to_timestamp_ntz(F.col(source))
    out = df.withColumn(f"{prefix}_at_local", local)
    local = F.col(f"{prefix}_at_local")
    out = out.withColumn(f"{prefix}_tz_status", dst_status(local))
    return out.withColumn(
        f"{prefix}_at_utc",
        F.when(F.col(f"{prefix}_tz_status") == OK, ny_instant(local)),
    )


def with_local_times(df: DataFrame) -> DataFrame:
    out = _time_columns(df, "started_at", "started")
    out = _time_columns(out, "ended_at", "ended")
    return (out
            .withColumn("start_date", F.to_date(F.col("started_at_local")))
            .withColumn("start_hour", F.hour(F.col("started_at_local"))))
