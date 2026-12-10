"""Silver trips: dedup and conflict split of Trip History Bronze rows (BAT-08, BAT-09).

Pure DataFrame transforms, no I/O. Input is Bronze: the 13 source columns as
strings plus source_month and source_file. Output:
  kept       one row per ride_id whose records are identical
  conflicts  every record of a ride_id whose records differ (goes to the audit,
             built by batch/utils/conflict_audit.py)
  rejected   rows without a ride_id (counted in the job log, in neither table)

Policy (contracts 1.1; proposal, not yet confirmed with Khang): a conflicting
ride_id is excluded from silver.trips and listed in the audit. Nothing is merged
silently. Identical records (same record_hash) collapse to one row.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ingestion.trip_history.manifest import TRIP_COLUMNS


def with_record_hash(df: DataFrame) -> DataFrame:
    """record_hash: SHA-256 over the 13 source columns. NULL is kept as JSON null, distinct from ''."""
    payload = F.to_json(
        F.struct(*[F.col(c) for c in TRIP_COLUMNS]),
        {"ignoreNullFields": "false"},
    )
    return df.withColumn("record_hash", F.sha2(payload, 256))


def has_ride_id() -> Column:
    return F.col("ride_id").isNotNull() & (F.trim(F.col("ride_id")) != "")


def split_duplicates(df: DataFrame):
    """Return (kept, conflicts, rejected) from Bronze rows."""
    hashed = with_record_hash(df)
    rejected = hashed.filter(~has_ride_id())
    valid = hashed.filter(has_ride_id())

    hashes_per_id = valid.groupBy("ride_id").agg(F.countDistinct("record_hash").alias("n_hashes"))
    conflict_ids = hashes_per_id.filter(F.col("n_hashes") > 1).select("ride_id")

    conflicts = valid.join(conflict_ids, "ride_id", "inner")
    clean = valid.join(conflict_ids, "ride_id", "left_anti")

    # Identical records share one hash: keep the first one in a deterministic order.
    window = Window.partitionBy("ride_id").orderBy("source_month", "source_file")
    kept = (clean.withColumn("_rn", F.row_number().over(window))
                 .filter(F.col("_rn") == 1)
                 .drop("_rn"))
    return kept, conflicts, rejected
