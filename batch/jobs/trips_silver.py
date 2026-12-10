"""Silver Trip History (BAT-07 .. BAT-11): dedup, DST-aware times, conflict audit.

Reads lakehouse.bronze.citibike_trips at one pinned snapshot and replaces:
  lakehouse.silver.trips                 one row per valid ride_id whose records are identical
  lakehouse.silver.trips_conflict_audit  every record of a conflicting ride_id, with row_number

Run in two phases.

Prepare (nothing is written). Everything below must succeed, else the job exits 1
and both tables keep their current snapshots:
  * existing tables must have exactly the expected schema (never altered or dropped);
  * for each month with conflicts, the Bronze snapshot that loaded the month must name
    the same staging generation and archive as the ready manifest
    (batch/utils/source_provenance.py), and each staged CSV must match the manifest's
    size, SHA-256 and record count;
  * row_number is the 1-based logical record of the staged CSV, counted on the CSV as
    parsed by Spark with Bronze's exact reader options (so quoting, CRLF, NULLs and
    blank lines follow Bronze), and every conflicting record must match exactly one
    staged record;
  * silver.trips is materialized (localCheckpoint) and checked: unique non-NULL
    ride_id, row counts reconcile with Bronze, column types as expected.

Publish: two Iceberg overwrite commits, audit first, then silver.trips. Both carry
the snapshot properties citibike.silver-run-id (same value), citibike.bronze-snapshot-id
and citibike.silver-publish-step (1/2, 2/2). The pair is a consistent publication only
when both current snapshots carry the same run id (`--status` prints the state). If the job
stops between the commits, the audit is new and silver.trips is still the previous
publication (state PARTIAL); the recovery is to rerun the job, which recomputes both
tables from Bronze and replaces both.

Operating contract (batch/README.md, "Consumer contract"): one Silver writer at a time;
downstream batch work never overlaps a Silver run and starts only after the Silver job
exited 0 and `--status` exits 0 (COMPLETE). PARTIAL, UNMARKED or UNKNOWN need a Silver
rerun first. Readers of the live tables during a run get no cross-table atomicity.

Decisions used here (proposal in docs/contracts.md 1.1, 1.2 and 5, to be confirmed):
conflicting ride_ids are excluded from silver.trips; row_number is option A
(batch/README.md, "Silver trips").

Run after Bronze has loaded the months:
  docker compose --profile tools run --rm spark-batch-silver
  docker compose --profile tools run --rm -e SILVER_STATUS_ONLY=1 spark-batch-silver   # state only

Runs on the Python of apache/spark:3.5.6 (3.8): no 3.9+ syntax.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from batch.jobs.trips_bronze import (
    CSV_READ_OPTIONS, create_spark_session, current_snapshot_id, load_manifest, source_schema,
)
from batch.utils.conflict_audit import (
    AUDIT_COLUMNS, RESOLUTION_REASON, RESOLUTION_STATUS, conflict_fields_by_ride,
)
from batch.utils.row_numbers import RowNumberError, assign_row_numbers
from batch.utils.source_provenance import (
    Snapshot, SourceIdentityError, check_source_identity, month_snapshot,
)
from batch.utils.trip_dedup import has_ride_id, split_duplicates
from batch.utils.trip_times import with_local_times
from batch.utils.trip_validation import trip_validity
from ingestion.trip_history.manifest import TRIP_COLUMNS

BRONZE = "lakehouse.bronze.citibike_trips"
SILVER = "lakehouse.silver.trips"
AUDIT = "lakehouse.silver.trips_conflict_audit"

# (column, Spark type). timestamp_ntz is Iceberg `timestamp` (wall clock, no zone);
# timestamp is Iceberg `timestamptz` (an instant).
SILVER_SCHEMA = [
    ("ride_id", "string"),
    ("rideable_type", "string"),
    ("started_at_local", "timestamp_ntz"),
    ("started_tz_status", "string"),
    ("started_at_utc", "timestamp"),
    ("ended_at_local", "timestamp_ntz"),
    ("ended_tz_status", "string"),
    ("ended_at_utc", "timestamp"),
    ("start_date", "date"),
    ("start_hour", "int"),
    ("start_station_id", "string"),
    ("end_station_id", "string"),
    ("member_casual", "string"),
    ("source_month", "string"),
    ("source_file", "string"),
    ("record_hash", "string"),
    ("silver_processed_at", "timestamp"),
    ("trip_validity", "string"),
]
AUDIT_SCHEMA = list(zip(AUDIT_COLUMNS, [
    "string", "string", "string", "string", "bigint", "timestamp", "string", "string", "string",
]))
SILVER_COLUMNS = [name for name, _ in SILVER_SCHEMA]

RUN_ID_KEY = "citibike.silver-run-id"
BRONZE_SNAPSHOT_KEY = "citibike.bronze-snapshot-id"
STEP_KEY = "citibike.silver-publish-step"

# Where a run stopped, relative to the two commits.
BEFORE_PUBLISH = "before-publish"
AUDIT_COMMIT = "audit-commit"
SILVER_COMMIT = "silver-commit"
AFTER_PUBLISH = "after-publish"
FAILURE_MESSAGES = {
    BEFORE_PUBLISH: "FAILED before publishing; both Silver tables unchanged",
    AUDIT_COMMIT: "FAILED at the audit commit (1/2); silver.trips unchanged, the audit unchanged or "
                  "replaced (see state); rerun the job",
    SILVER_COMMIT: "FAILED at the silver.trips commit (2/2); the audit holds this run, silver.trips "
                   "unchanged or replaced (see state); rerun the job",
    AFTER_PUBLISH: "both commits returned but the publication check FAILED; rerun the job",
}

# Silver publication states (publication_state).
COMPLETE = "COMPLETE"  # both current snapshots carry the same run id
PARTIAL = "PARTIAL"  # run ids differ or one is missing: a run stopped between commits
UNMARKED = "UNMARKED"  # both tables written by a job version without run ids
EMPTY = "EMPTY"  # neither table exists
UNKNOWN = "UNKNOWN"  # the state could not be read (catalog or table unreachable)


class SilverError(Exception):
    """Silver refuses to publish: input, schema or validation problem."""


class SilverFailure(Exception):
    """A run failed at `stage` (one of the constants above); `cause` is the original error."""

    def __init__(self, stage: str, cause: BaseException):
        super().__init__(f"{stage}: {cause}")
        self.stage = stage
        self.cause = cause


# --- tables ---------------------------------------------------------------

def ddl(table: str, schema: List[Tuple[str, str]]) -> str:
    columns = ", ".join(f"{name} {kind.upper()}" for name, kind in schema)
    return f"CREATE TABLE IF NOT EXISTS {table} ({columns}) USING iceberg"


def table_schema(spark: SparkSession, table: str) -> List[Tuple[str, str, bool]]:
    """(name, Spark type, nullable) per column; nullable False is an Iceberg required field."""
    return [(f.name, f.dataType.simpleString(), f.nullable) for f in spark.table(table).schema.fields]


def _describe(column: Tuple[str, str, bool]) -> str:
    name, kind, nullable = column
    return f"{name} {kind}{'' if nullable else ' NOT NULL'}"


def check_table(spark: SparkSession, table: str, expected: List[Tuple[str, str]]) -> None:
    """An existing table must have exactly the expected columns, types and nullability.

    Every column must be nullable (Iceberg optional), as ddl() creates them: the job writes
    NULLs (e.g. no UTC instant in a DST gap), so a required column would fail the second
    commit after the first one succeeded. Checked for both tables before either commit.
    Never altered or dropped.
    """
    if not spark.catalog.tableExists(table):
        return
    actual = table_schema(spark, table)
    wanted = [(name, kind, True) for name, kind in expected]
    if actual != wanted:
        diff = [f"{_describe(a)} != {_describe(e)}" for a, e in zip(actual, wanted) if a != e]
        if len(actual) != len(expected):
            diff.append(f"{len(actual)} columns != {len(expected)}")
        raise SilverError(
            f"{table} exists with a different schema ({'; '.join(diff)}). The job does not alter "
            f"or drop tables. Keep the old one under another name, e.g. "
            f"ALTER TABLE {table} RENAME TO {table}_legacy, then rerun (batch/README.md).")


def ensure_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    for table, schema in ((AUDIT, AUDIT_SCHEMA), (SILVER, SILVER_SCHEMA)):
        check_table(spark, table, schema)
        spark.sql(ddl(table, schema))
        check_table(spark, table, schema)


def _iceberg_table(spark: SparkSession, table: str):
    jvm = spark.sparkContext._jvm
    t = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    t.refresh()
    return t


def table_mark(spark: SparkSession, table: str) -> Optional[dict]:
    """Current snapshot id and Silver properties of a table; None if the table does not exist."""
    if not spark.catalog.tableExists(table):
        return None
    snapshot = _iceberg_table(spark, table).currentSnapshot()
    if snapshot is None:
        return {"snapshot_id": None, "run_id": None, "bronze_snapshot_id": None}
    summary = snapshot.summary()
    return {
        "snapshot_id": int(snapshot.snapshotId()),
        "run_id": summary.get(RUN_ID_KEY),
        "bronze_snapshot_id": summary.get(BRONZE_SNAPSHOT_KEY),
    }


def publication_state(spark: SparkSession) -> dict:
    audit, silver = table_mark(spark, AUDIT), table_mark(spark, SILVER)
    if audit is None and silver is None:
        state = EMPTY
    elif audit and silver and audit["run_id"] and audit["run_id"] == silver["run_id"]:
        state = COMPLETE
    elif audit and silver and not audit["run_id"] and not silver["run_id"]:
        state = UNMARKED
    else:
        state = PARTIAL
    return {"state": state, "audit": audit, "silver": silver}


# --- Bronze and its staged source -----------------------------------------

def bronze_snapshots(spark: SparkSession) -> Dict[int, Snapshot]:
    """Every snapshot of the Bronze table, read through the Iceberg API.

    Not the `<table>.snapshots` metadata table: with the REST catalog Spark first asks
    for namespace `bronze.citibike_trips`, which the REST server rejects with HTTP 400
    instead of 404, so the metadata-table fallback never happens.
    """
    snapshots = {}
    iterator = _iceberg_table(spark, BRONZE).snapshots().iterator()
    while iterator.hasNext():
        s = iterator.next()
        parent = s.parentId()
        summary = s.summary()
        snapshot_id = int(s.snapshotId())
        snapshots[snapshot_id] = Snapshot(
            snapshot_id, None if parent is None else int(parent), str(s.operation()),
            {str(k): str(summary.get(k)) for k in summary.keySet()})
    return snapshots


def verify_staged_object(spark: SparkSession, uri: str, member: dict) -> None:
    """Size and SHA-256 of the staged object must equal the manifest (hashed in the JVM)."""
    rows = (spark.read.format("binaryFile").load(uri)
            .select("length", F.sha2(F.col("content"), 256).alias("sha256")).collect())
    if len(rows) != 1:
        raise SourceIdentityError(f"{uri}: expected one staged object, found {len(rows)}")
    if rows[0]["length"] != member["size_bytes"] or rows[0]["sha256"] != member.get("sha256"):
        raise SourceIdentityError(
            f"{uri}: size {rows[0]['length']} / sha256 {rows[0]['sha256'][:12]}... does not match the "
            f"manifest ({member['size_bytes']} / {str(member.get('sha256'))[:12]}...)")


def read_staged_records(spark: SparkSession, uri: str, ride_ids) -> Tuple[int, Dict[str, list]]:
    """Parse one staged CSV exactly as Bronze does and number its records.

    Returns (records in the file, ride_id -> [(record_number, 13 values)] for the wanted ids).
    A multiLine CSV file is not splittable, so it is read as one partition in file order;
    the record number is the rank of monotonically_increasing_id within that partition.
    """
    df = spark.read.schema(source_schema()).options(**CSV_READ_OPTIONS).csv(uri)
    partitions = df.rdd.getNumPartitions()
    if partitions != 1:
        raise RowNumberError(f"{uri}: read as {partitions} partitions, expected 1")
    numbered = (df.withColumn("_pos", F.monotonically_increasing_id())
                  .withColumn("_record", F.row_number().over(Window.orderBy("_pos"))))
    total = df.count()
    found: Dict[str, list] = {}
    rows = (numbered.where(F.col("ride_id").isin(sorted(ride_ids)))
                    .select("_record", *TRIP_COLUMNS).collect())
    for r in sorted(rows, key=lambda r: r["_record"]):
        found.setdefault(r["ride_id"], []).append((r["_record"], tuple(r[c] for c in TRIP_COLUMNS)))
    return total, found


def locate_row_numbers(spark: SparkSession, raw_root: str, conflict_rows, snapshots: Dict[int, Snapshot],
                       bronze_snapshot: int) -> Dict[int, int]:
    """conflict_rows: (row_id, source_month, source_file, ride_id, values). Returns row_id -> row_number."""
    by_month: Dict[str, list] = {}
    for row in conflict_rows:
        by_month.setdefault(row[1], []).append(row)

    numbers: Dict[int, int] = {}
    for ym in sorted(by_month):
        manifest = load_manifest(spark, raw_root, ym)
        snapshot = month_snapshot(snapshots, bronze_snapshot, ym)
        check_source_identity(ym, snapshot.summary, manifest)
        members = {m["source_file"]: m for m in manifest["csv_members"]}

        by_file: Dict[str, list] = {}
        for row in by_month[ym]:
            by_file.setdefault(row[2], []).append(row)
        located = {}
        pending = []
        for source_file in sorted(by_file):
            rows = by_file[source_file]
            member = members.get(source_file)
            if member is None:
                raise SourceIdentityError(f"{ym}/{source_file}: not in the ready manifest; rerun Bronze for {ym}")
            uri = f"{raw_root}/{member['staged_key']}"
            verify_staged_object(spark, uri, member)
            total, found = read_staged_records(spark, uri, {row[3] for row in rows})
            if total != member["row_count"]:
                raise SourceIdentityError(f"{uri}: {total} records != manifest row_count {member['row_count']}")
            for ride_id, records in found.items():
                located[(source_file, ride_id)] = records
            pending.extend((row[0], source_file, row[3], row[4]) for row in rows)
        numbers.update(assign_row_numbers(pending, located))
    return numbers


# --- prepare --------------------------------------------------------------

def run_timestamp(run_at: datetime) -> Column:
    """The run time as an instant, independent of the session time zone."""
    micros = int(run_at.timestamp() * 1_000_000)
    return F.timestamp_micros(F.lit(micros))


def prepare(spark: SparkSession, raw_root: str, run_at: datetime):
    """Compute and validate both outputs. Returns (silver_df, audit_df, bronze_snapshot, stats)."""
    check_table(spark, AUDIT, AUDIT_SCHEMA)
    check_table(spark, SILVER, SILVER_SCHEMA)

    bronze_snapshot = current_snapshot_id(spark, BRONZE)
    if bronze_snapshot < 0:
        raise SilverError(f"{BRONZE} has no snapshot; load Bronze first")
    bronze = spark.sql(f"SELECT * FROM {BRONZE} VERSION AS OF {bronze_snapshot}")
    kept, conflicts, rejected = split_duplicates(bronze)

    collected = (conflicts.select("ride_id", "record_hash", "source_month", "source_file", *TRIP_COLUMNS[1:])
                 .collect())
    conflict_rows = [
        (i, r["source_month"], r["source_file"], r["ride_id"], tuple(r[c] for c in TRIP_COLUMNS))
        for i, r in enumerate(collected)
    ]
    numbers = locate_row_numbers(spark, raw_root, conflict_rows, bronze_snapshots(spark), bronze_snapshot)
    fields = conflict_fields_by_ride((row[3], row[4]) for row in conflict_rows)
    audit_rows = sorted(
        (r["ride_id"], r["record_hash"], r["source_month"], r["source_file"], numbers[i],
         fields[r["ride_id"]], RESOLUTION_STATUS, RESOLUTION_REASON)
        for i, r in enumerate(collected)
    )
    audit = (spark.createDataFrame(
                audit_rows,
                "ride_id STRING, record_hash STRING, source_month STRING, source_file STRING, "
                "row_number BIGINT, conflict_fields STRING, resolution_status STRING, resolution_reason STRING")
             .withColumn("detected_at", run_timestamp(run_at))
             .select(*AUDIT_COLUMNS))

    silver = (trip_validity(with_local_times(kept))
              .withColumn("silver_processed_at", run_timestamp(run_at))
              .select(*SILVER_COLUMNS)
              .localCheckpoint(eager=True))

    stats = validate_outputs(bronze, silver, audit, audit_rows)
    stats["rejected_without_ride_id"] = rejected.count()
    stats["bronze_snapshot_id"] = bronze_snapshot
    return silver, audit, bronze_snapshot, stats


def validate_outputs(bronze: DataFrame, silver: DataFrame, audit: DataFrame, audit_rows) -> dict:
    """Checks on the materialized outputs; any failure stops the run before publication."""
    problems = []
    for name, df, expected in (("silver.trips", silver, SILVER_SCHEMA),
                               ("conflict audit", audit, AUDIT_SCHEMA)):
        actual = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
        if actual != expected:
            problems.append(f"{name} columns {actual} != {expected}")

    s = silver.agg(F.count(F.lit(1)).alias("rows"),
                   F.countDistinct("ride_id").alias("ids"),
                   F.sum(F.col("ride_id").isNull().cast("int")).alias("null_ids")).first()
    silver_rows, null_ids = s["rows"], s["null_ids"] or 0
    if s["ids"] != silver_rows or null_ids:
        problems.append(f"silver.trips: {silver_rows} rows, {s['ids']} distinct ride_id, {null_ids} NULL")

    conflict_ids = {r[0] for r in audit_rows}
    valid_ids = bronze.where(has_ride_id()).select("ride_id").distinct().count()
    if valid_ids != silver_rows + len(conflict_ids):
        problems.append(f"Bronze has {valid_ids} valid ride_ids != silver {silver_rows} + "
                        f"conflicting {len(conflict_ids)}")
    positions = [(r[2], r[3], r[4]) for r in audit_rows]
    if any(not isinstance(p[2], int) or p[2] < 1 for p in positions) or len(set(positions)) != len(positions):
        problems.append("conflict audit: row_number missing, not positive or not unique per file")
    if problems:
        raise SilverError("; ".join(problems))
    return {"silver_rows": silver_rows, "conflict_records": len(audit_rows),
            "conflict_ride_ids": len(conflict_ids)}


# --- publish --------------------------------------------------------------

def _overwrite(df: DataFrame, table: str, run_id: str, bronze_snapshot: int, step: str) -> None:
    (df.writeTo(table)
       .option(f"snapshot-property.{RUN_ID_KEY}", run_id)
       .option(f"snapshot-property.{BRONZE_SNAPSHOT_KEY}", str(bronze_snapshot))
       .option(f"snapshot-property.{STEP_KEY}", step)
       .overwrite(F.lit(True)))


def run_silver(spark: SparkSession, raw_root: str, run_id: Optional[str] = None,
               after_audit_commit: Optional[Callable[[], None]] = None) -> dict:
    """Prepare, then publish the audit (1/2) and silver.trips (2/2). Raises SilverFailure.

    after_audit_commit is a test hook called between the two commits.
    """
    run_id = run_id or uuid.uuid4().hex
    run_at = datetime.now(timezone.utc)
    try:
        silver, audit, bronze_snapshot, stats = prepare(spark, raw_root, run_at)
        ensure_tables(spark)
    except Exception as exc:
        raise SilverFailure(BEFORE_PUBLISH, exc) from exc
    try:
        _overwrite(audit, AUDIT, run_id, bronze_snapshot, "1/2")
    except Exception as exc:
        raise SilverFailure(AUDIT_COMMIT, exc) from exc
    try:
        if after_audit_commit is not None:
            after_audit_commit()
        _overwrite(silver, SILVER, run_id, bronze_snapshot, "2/2")
    except Exception as exc:
        raise SilverFailure(SILVER_COMMIT, exc) from exc
    try:
        state = publication_state(spark)
        if state["state"] != COMPLETE or state["silver"]["run_id"] != run_id:
            raise SilverError(f"publication state after both commits: {state}")
    except Exception as exc:
        raise SilverFailure(AFTER_PUBLISH, exc) from exc
    stats["run_id"] = run_id
    return stats


def status_report(spark: SparkSession) -> Tuple[dict, int]:
    """(state, exit code) for SILVER_STATUS_ONLY / --status: the downstream gate.

    Exit 0 only for COMPLETE. Any error reading the state is UNKNOWN (exit 1), never success.
    """
    try:
        state = publication_state(spark)
    except Exception as exc:
        return {"state": UNKNOWN, "error": describe_error(exc)}, 1
    return state, 0 if state["state"] == COMPLETE else 1


def describe_error(exc: BaseException) -> str:
    java = getattr(exc, "java_exception", None)
    text = str(java.toString()) if java is not None else str(exc)
    return f"{type(exc).__name__}: {' '.join(text.split())[:1000]}"


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build Silver trips and the conflict audit from Bronze.")
    parser.add_argument("--raw-root", default=os.environ.get("TRIP_RAW_ROOT")
                        or f"s3a://{os.environ.get('RAW_BUCKET', 'raw')}")
    parser.add_argument("--status", action="store_true",
                        default=os.environ.get("SILVER_STATUS_ONLY") == "1",
                        help="print the publication state of the two Silver tables and exit (0 if COMPLETE); "
                             "also SILVER_STATUS_ONLY=1")
    return parser.parse_args(argv)


def configure(spark: SparkSession) -> None:
    # Unparsable time strings become NULL (contracts 1.2 proposal), not an error.
    spark.conf.set("spark.sql.ansi.enabled", "false")
    # As in Bronze: parse every column of every record, so FAILFAST sees malformed records.
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")


def main(argv=None) -> int:
    args = parse_args(argv)
    spark = create_spark_session("citibike-trips-silver")
    try:
        configure(spark)
        if args.status:
            state, code = status_report(spark)
            print(json.dumps(state), flush=True)
            return code
        try:
            stats = run_silver(spark, args.raw_root.rstrip("/"))
        except SilverFailure as failure:
            print(f"{FAILURE_MESSAGES[failure.stage]}: {describe_error(failure.cause)}", flush=True)
            try:
                print(f"publication state: {json.dumps(publication_state(spark))}", flush=True)
            except Exception as exc:  # diagnostic only; the run already failed
                print(f"publication state unreadable: {describe_error(exc)}", flush=True)
            return 1
        print(f"OK: {json.dumps(stats)}", flush=True)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
