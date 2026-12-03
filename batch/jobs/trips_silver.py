"""Silver Trip History (BAT-07 .. BAT-10): dedup, DST-aware times, conflict audit.

Reads lakehouse.bronze.citibike_trips and, in one run:
  lakehouse.silver.trips                 one row per valid ride_id whose records are identical
  lakehouse.silver.trips_conflict_audit  every record of a conflicting ride_id, with row_number
Row numbers are computed before anything is written: if matching fails the job
stops and both tables keep their previous content. Both tables are overwritten
on each run, so a rerun gives the same result.

Decisions used here (proposal in docs/contracts.md 1.1 and 5, to be confirmed):
conflicting ride_ids are excluded from silver.trips; row_number is option A
(batch/README.md, "Silver handoff").

Run after Bronze has loaded the months:
  docker compose --profile tools run --rm spark-batch-silver
"""
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

from batch.jobs.trips_bronze import create_spark_session, load_manifest
from batch.utils.csv_locator import records_by_id
from batch.utils.row_numbers import RowNumberError, assign_row_numbers
from batch.utils.trip_dedup import split_duplicates, with_conflict_fields
from batch.utils.trip_times import with_local_times
from batch.utils.trip_validation import trip_validity
from ingestion.trip_history.manifest import TRIP_COLUMNS

BRONZE = "lakehouse.bronze.citibike_trips"
SILVER = "lakehouse.silver.trips"
AUDIT = "lakehouse.silver.trips_conflict_audit"

SILVER_DDL = f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  ride_id STRING,
  rideable_type STRING,
  started_at_local TIMESTAMP,
  started_tz_status STRING,
  started_at_utc TIMESTAMP,
  ended_at_local TIMESTAMP,
  ended_tz_status STRING,
  ended_at_utc TIMESTAMP,
  start_date DATE,
  start_hour INT,
  start_station_id STRING,
  end_station_id STRING,
  member_casual STRING,
  source_month STRING,
  source_file STRING,
  record_hash STRING,
  silver_processed_at TIMESTAMP,
  trip_validity STRING
) USING iceberg
"""

AUDIT_DDL = f"""
CREATE TABLE IF NOT EXISTS {AUDIT} (
  ride_id STRING,
  record_hash STRING,
  source_month STRING,
  source_file STRING,
  row_number BIGINT,
  detected_at TIMESTAMP,
  conflict_fields STRING,
  resolution_status STRING,
  resolution_reason STRING
) USING iceberg
"""

SILVER_COLUMNS = [
    "ride_id", "rideable_type",
    "started_at_local", "started_tz_status", "started_at_utc",
    "ended_at_local", "ended_tz_status", "ended_at_utc",
    "start_date", "start_hour", "start_station_id", "end_station_id",
    "member_casual", "source_month", "source_file", "record_hash", "silver_processed_at",  "trip_validity",
]


def read_staged_text(spark, raw_root: str, staged_key: str) -> str:
    """The whole staged CSV as text. Only conflicting files are read, which is rare."""
    uri = f"{raw_root}/{staged_key}"
    files = spark.sparkContext.wholeTextFiles(uri).collect()
    if len(files) != 1:
        raise RowNumberError(f"{uri}: expected one staged file, found {len(files)}")
    return files[0][1]


def locate_row_numbers(spark, raw_root: str, conflict_rows) -> dict:
    """conflict_rows: (row_id, source_month, source_file, ride_id, values). Returns row_id -> row_number."""
    by_month = {}
    for row in conflict_rows:
        by_month.setdefault(row[1], []).append(row)

    numbers = {}
    for ym in sorted(by_month):
        manifest = load_manifest(spark, raw_root, ym)
        members = {m["source_file"]: m for m in manifest["csv_members"]}
        by_file = {}
        for row in by_month[ym]:
            by_file.setdefault(row[2], []).append(row)

        located = {}
        pending = []
        for source_file, rows in by_file.items():
            member = members.get(source_file)
            if member is None:
                raise RowNumberError(f"{ym}/{source_file}: not in the ready manifest; rerun Bronze")
            text = read_staged_text(spark, raw_root, member["staged_key"])
            ride_ids = {row[3] for row in rows}
            for ride_id, records in records_by_id(text, ride_ids, source_file).items():
                located[(source_file, ride_id)] = records
            pending.extend((row[0], source_file, row[3], row[4]) for row in rows)

        numbers.update(assign_row_numbers(pending, located))
    return numbers


def main(argv=None) -> int:
    raw_root = (os.environ.get("TRIP_RAW_ROOT")
                or f"s3a://{os.environ.get('RAW_BUCKET', 'raw')}").rstrip("/")
    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    spark = create_spark_session("citibike-trips-silver")
    try:
        bronze = spark.table(BRONZE)
        kept, conflicts, rejected = split_duplicates(bronze)

        # Row ids make audit rows match their row numbers; cache so the ids stay fixed.
        conflicts = conflicts.withColumn("_row_id", F.monotonically_increasing_id()).persist()
        conflict_count = conflicts.count()

        # Compute every row number first: a failure here must leave both tables untouched.
        rows = conflicts.select("_row_id", "source_month", "source_file", "ride_id", *TRIP_COLUMNS).collect()
        conflict_rows = [
            (r["_row_id"], r["source_month"], r["source_file"], r["ride_id"],
             tuple(r[c] for c in TRIP_COLUMNS))
            for r in rows
        ]
        numbers = locate_row_numbers(spark, raw_root, conflict_rows)
        if len(numbers) != conflict_count:
            raise RowNumberError(f"matched {len(numbers)} of {conflict_count} conflicting records")

        spark.sql(SILVER_DDL)
        spark.sql(AUDIT_DDL)

        silver = (trip_validity(with_local_times(kept))
                  .withColumn("silver_processed_at", F.to_timestamp(F.lit(run_ts))))
        silver.select(*SILVER_COLUMNS).writeTo(SILVER).overwrite(F.lit(True))

        mapping = spark.createDataFrame(
            [(row_id, number) for row_id, number in numbers.items()],
            "_row_id LONG, row_number BIGINT",
        )
        audit = (with_conflict_fields(conflicts)
                 .join(mapping, "_row_id")
                 .select(
                     "ride_id", "record_hash", "source_month", "source_file", "row_number",
                     F.to_timestamp(F.lit(run_ts)).alias("detected_at"),
                     "conflict_fields",
                     F.lit("EXCLUDED_FROM_SILVER").alias("resolution_status"),
                     F.lit("conflicting content for the same ride_id; kept for audit, not merged")
                      .alias("resolution_reason"),
                 ))
        audit.writeTo(AUDIT).overwrite(F.lit(True))

        print(f"silver.trips: {silver.count()} rows; conflict audit: {conflict_count} records; "
              f"rejected without ride_id: {rejected.count()}", flush=True)
        return 0
    except RowNumberError as exc:
        print(f"FAILED before writing silver tables: {exc}", flush=True)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
