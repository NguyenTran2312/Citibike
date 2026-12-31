"""Bronze Trip History: staged CSVs -> lakehouse.bronze.citibike_trips (BAT-04, BAT-05).

For each requested month the job:
  1. reads raw/trip_history/nyc/year=YYYY/month=MM/manifest.json and requires a
     ready version-2 manifest (written by ingestion/trip_history/downloader.py);
  2. checks that every staged CSV the manifest lists exists with its recorded size;
  3. reads exactly those objects (never a wildcard) with an explicit 13-field
     string schema, the manifest's CSV dialect, header validation and FAILFAST;
  4. requires the per-file record counts to equal the manifest before writing;
  5. replaces the month with one Iceberg overwrite commit filtered on the
     identity partition source_month, after checking the table's partition spec.
A failure in steps 1-4 leaves the month's previous Bronze rows untouched. If the
overwrite itself raises, the job compares the table's current snapshot with the
one before the write and reports whether it is unchanged or the commit status is
unknown; a failure after the overwrite returned is reported as committed. Other
months are never rewritten. Exit status is 1 if any month failed.

Runs on the Python of apache/spark:3.5.6 (3.8): no 3.9+ syntax.
"""
from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import sys
from datetime import datetime, timezone
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Same list and order as ingestion/trip_history/manifest.py TRIP_COLUMNS
# (tests/batch/test_trips_bronze.py checks they stay equal).
CITI_BIKE_13_COLS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
]
LINEAGE_COLS = ["source_month", "source_file", "ingested_at"]
BRONZE_COLUMNS = CITI_BIKE_13_COLS + LINEAGE_COLS

MANIFEST_VERSION = 2
STATUS_READY = "ready"
SAFE_FILE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*\.csv$")

# Must match manifest.CSV_DIALECT: RFC 4180, quoted fields may contain newlines,
# quotes escaped by doubling. enforceSchema=false makes Spark compare each
# file's header with the schema instead of applying the schema by position.
EXPECTED_DIALECT = {
    "encoding": "utf-8",
    "delimiter": ",",
    "quote": '"',
    "escape": '"',
    "multiline_fields": True,
    "header": True,
}
CSV_READ_OPTIONS = {
    "header": "true",
    "enforceSchema": "false",
    "multiLine": "true",
    "sep": ",",
    "quote": '"',
    "escape": '"',
    "encoding": "UTF-8",
    "mode": "FAILFAST",
}


class BronzeInputError(Exception):
    """The month's staged input is missing, not ready or does not match its manifest."""


# Where a month failed, relative to its Iceberg commit.
BEFORE_WRITE = "before-write"  # nothing was written
WRITE_NOT_COMMITTED = "write-not-committed"  # overwrite raised; current snapshot unchanged
WRITE_COMMIT_UNKNOWN = "write-commit-unknown"  # overwrite raised; snapshot changed or unreadable
AFTER_COMMIT = "after-commit"  # overwrite returned (committed); a later check failed

FAILURE_MESSAGES = {
    BEFORE_WRITE: "FAILED before writing; previous Bronze rows unchanged",
    WRITE_NOT_COMMITTED: "FAILED during the overwrite; current snapshot unchanged, previous Bronze rows unchanged",
    WRITE_COMMIT_UNKNOWN: "FAILED during the overwrite; commit status UNKNOWN (current snapshot changed or could "
                          "not be read); inspect the table's snapshot history before relying on the month",
    AFTER_COMMIT: "overwrite COMMITTED (the month holds the new rows), then a post-commit check FAILED; "
                  "inspect the table's snapshot history",
}


class MonthFailure(Exception):
    """A month failed at `stage` (one of the constants above); `cause` is the original error."""

    def __init__(self, stage: str, cause: BaseException):
        super().__init__(f"{stage}: {cause}")
        self.stage = stage
        self.cause = cause


def _sanitize_identifier(raw: Optional[str], fallback: str) -> str:
    """Keep only safe SQL/URI identifier characters and strip control/CRLF chars."""
    if not raw:
        return fallback
    cleaned = re.sub(r"[^A-Za-z0-9_.]", "", raw.strip())
    return cleaned or fallback


def _sanitize_ym(raw_ym: str) -> str:
    cleaned = raw_ym.strip()
    if not re.fullmatch(r"\d{4}-\d{2}", cleaned):
        raise ValueError(f"Invalid YYYY-MM value: {raw_ym!r}")
    return cleaned


def source_schema() -> StructType:
    return StructType([StructField(c, StringType(), nullable=True) for c in CITI_BIKE_13_COLS])


def build_bronze_schema() -> StructType:
    """Schema of the Bronze table: 13 source strings + 3 lineage strings, all nullable in Iceberg."""
    return StructType([StructField(c, StringType(), nullable=True) for c in BRONZE_COLUMNS])


def iter_months(start_ym: str, end_ym: str) -> List[str]:
    start_ym = _sanitize_ym(start_ym)
    end_ym = _sanitize_ym(end_ym)
    sy, sm = map(int, start_ym.split("-"))
    ey, em = map(int, end_ym.split("-"))
    if not (1 <= sm <= 12 and 1 <= em <= 12):
        raise ValueError(f"Month out of range in {start_ym} .. {end_ym}")
    if (sy, sm) > (ey, em):
        raise ValueError(f"Start month {start_ym} is after end month {end_ym}")

    months: List[str] = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        months.append(f"{y:04d}-{m:02d}")
        if m == 12:
            y += 1
            m = 1
        else:
            m += 1
    return months


def manifest_location(raw_root: str, ym: str) -> str:
    year, month = ym.split("-")
    return f"{raw_root}/trip_history/nyc/year={year}/month={month}/manifest.json"


def parse_manifest(text: str, ym: str) -> dict:
    """Validate a manifest for Bronze; returns it with csv_members checked. Pure Python."""
    try:
        data = json.loads(text)
    except ValueError as exc:
        raise BronzeInputError(f"{ym}: manifest is not JSON ({exc})")

    def need(cond: bool, what: str) -> None:
        if not cond:
            raise BronzeInputError(f"{ym}: manifest {what}")

    need(isinstance(data, dict), "is not an object")
    need(data.get("manifest_version") == MANIFEST_VERSION,
         f"version {data.get('manifest_version')!r} is not {MANIFEST_VERSION}; rerun the downloader")
    need(data.get("status") == STATUS_READY, f"status is {data.get('status')!r}, not {STATUS_READY!r}")
    need(data.get("month") == ym, f"is for month {data.get('month')!r}")
    need(data.get("csv_dialect") == EXPECTED_DIALECT, f"CSV dialect {data.get('csv_dialect')!r} is not supported")
    members = data.get("csv_members")
    need(isinstance(members, list) and len(members) > 0, "lists no CSV members")
    prefix = f"trip_history/staging/{ym}/"
    seen = set()
    total = 0
    for member in members:
        name = member.get("source_file")
        key = member.get("staged_key", "")
        need(isinstance(name, str) and SAFE_FILE_NAME.match(name) is not None, f"source_file {name!r} is invalid")
        need(name not in seen, f"lists {name!r} twice")
        seen.add(name)
        need(isinstance(key, str) and key.startswith(prefix) and posixpath.basename(key) == name
             and ".." not in key.split("/"), f"staged_key {key!r} is not under {prefix}")
        need(member.get("headers") == CITI_BIKE_13_COLS, f"{name}: header {member.get('headers')!r} is not the 13 source fields")
        count = member.get("row_count")
        need(isinstance(count, int) and not isinstance(count, bool) and count >= 0, f"{name}: row_count {count!r}")
        size = member.get("size_bytes")
        need(isinstance(size, int) and not isinstance(size, bool) and size > 0, f"{name}: size_bytes {size!r}")
        total += count
    need(total > 0, "has no records; refusing to replace the month with nothing")
    need(data.get("total_records") == total, f"total_records {data.get('total_records')!r} != sum of members {total}")
    return data


def load_manifest(spark: SparkSession, raw_root: str, ym: str) -> dict:
    path = manifest_location(raw_root, ym)
    if not _path_status(spark, path):
        raise BronzeInputError(f"{ym}: no manifest at {path}; month is not staged")
    # wholetext must be the text() argument: text() resets the option to its own default (False).
    rows = spark.read.text(path, wholetext=True).collect()
    if len(rows) != 1:
        raise BronzeInputError(f"{ym}: unreadable manifest {path}")
    return parse_manifest(rows[0][0], ym)


def _path_status(spark: SparkSession, uri: str):
    """Hadoop FileStatus of uri, or None if it does not exist."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return None
    return fs.getFileStatus(path)


def check_staged_objects(spark: SparkSession, raw_root: str, manifest: dict) -> List[str]:
    """Paths of the manifest's staged CSVs; each must exist with its recorded size."""
    paths = []
    problems = []
    for member in manifest["csv_members"]:
        uri = f"{raw_root}/{member['staged_key']}"
        status = _path_status(spark, uri)
        if status is None:
            problems.append(f"{member['staged_key']}: missing")
        elif status.getLen() != member["size_bytes"]:
            problems.append(f"{member['staged_key']}: size {status.getLen()} != manifest {member['size_bytes']}")
        paths.append(uri)
    if problems:
        raise BronzeInputError(f"{manifest['month']}: staged objects do not match the manifest: " + "; ".join(problems))
    return paths


def read_month(spark: SparkSession, paths: List[str], ym: str, ingested_at: str) -> DataFrame:
    raw_df = spark.read.schema(source_schema()).options(**CSV_READ_OPTIONS).csv(paths)
    return raw_df.select(
        *[F.col(c) for c in CITI_BIKE_13_COLS],
        F.lit(ym).alias("source_month"),
        F.col("_metadata.file_name").alias("source_file"),
        F.lit(ingested_at).alias("ingested_at"),
    )


def validate_month(df: DataFrame, manifest: dict) -> int:
    """Full parse of every staged file; per-file record counts must equal the manifest."""
    counts = {r["source_file"]: r["count"] for r in df.groupBy("source_file").count().collect()}
    expected = {m["source_file"]: m["row_count"] for m in manifest["csv_members"]}
    if any(counts.get(name, 0) != n for name, n in expected.items()) or set(counts) - set(expected):
        raise BronzeInputError(
            f"{manifest['month']}: records read per file {dict(sorted(counts.items()))} "
            f"!= manifest {dict(sorted(expected.items()))}"
        )
    return sum(counts.values())


def ensure_table(spark: SparkSession, full_table: str) -> None:
    """Create the table if needed and check it is the schema/partitioning this job overwrites."""
    catalog, namespace = full_table.split(".")[:2]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    columns = ", ".join(f"{c} STRING" for c in BRONZE_COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full_table} ({columns}) USING iceberg PARTITIONED BY (source_month)")

    fields = [(f.name, f.dataType.simpleString()) for f in spark.table(full_table).schema.fields]
    if fields != [(c, "string") for c in BRONZE_COLUMNS]:
        raise RuntimeError(f"{full_table}: schema {fields} is not the Bronze trip schema")
    jvm = spark.sparkContext._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, full_table)
    spec = table.spec()
    spec_fields = [spec.fields().get(i) for i in range(spec.fields().size())]
    described = [(table.schema().findColumnName(f.sourceId()), f.transform().toString()) for f in spec_fields]
    # The overwrite filter source_month = <ym> must select whole data files, never part of one.
    if described != [("source_month", "identity")] or table.specs().size() != 1:
        raise RuntimeError(f"{full_table}: partition spec {described} (specs={table.specs().size()}) "
                           f"is not identity(source_month); refusing to overwrite")


def replace_month(df: DataFrame, full_table: str, ym: str, manifest: dict) -> None:
    """One Iceberg commit: delete the month's files and add the new ones, or nothing."""
    (
        df.writeTo(full_table)
        .option("snapshot-property.citibike.source-month", ym)
        .option("snapshot-property.citibike.archive-sha256", str(manifest.get("sha256", "")))
        .option("snapshot-property.citibike.staging-generation", str(manifest.get("generation", "")))
        .overwrite(F.col("source_month") == F.lit(ym))
    )


def current_snapshot_id(spark: SparkSession, full_table: str) -> int:
    """Current Iceberg snapshot id of the table as the catalog sees it now (-1 if none)."""
    jvm = spark.sparkContext._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, full_table)
    table.refresh()
    snapshot = table.currentSnapshot()
    return -1 if snapshot is None else int(snapshot.snapshotId())


def run_month(spark: SparkSession, ym: str, raw_root: str, full_table: str, ingested_at: str) -> int:
    """Validate and replace one month; raises MonthFailure saying whether the overwrite committed."""
    try:
        manifest = load_manifest(spark, raw_root, ym)
        paths = check_staged_objects(spark, raw_root, manifest)
        df = read_month(spark, paths, ym, ingested_at)
        rows = validate_month(df, manifest)
        before = current_snapshot_id(spark, full_table)
    except Exception as exc:
        raise MonthFailure(BEFORE_WRITE, exc) from exc
    try:
        replace_month(df, full_table, ym, manifest)
    except Exception as exc:
        try:  # single writer: a new current snapshot can only be this overwrite
            stage = WRITE_NOT_COMMITTED if current_snapshot_id(spark, full_table) == before else WRITE_COMMIT_UNKNOWN
        except Exception:
            stage = WRITE_COMMIT_UNKNOWN
        raise MonthFailure(stage, exc) from exc
    try:
        committed = spark.table(full_table).where(F.col("source_month") == ym).count()
        if committed != rows:
            raise RuntimeError(f"{ym}: committed {committed} rows but validated {rows}")
    except Exception as exc:
        raise MonthFailure(AFTER_COMMIT, exc) from exc
    print(f"[{ym}] Bronze replaced: {rows} rows from {len(paths)} files "
          f"(archive sha256={str(manifest.get('sha256'))[:12]}...)", flush=True)
    return rows


def describe_error(exc: BaseException) -> str:
    """One line for logs; for a Py4JJavaError the Java exception carries the reason."""
    java = getattr(exc, "java_exception", None)
    text = str(java.toString()) if java is not None else str(exc)
    return f"{type(exc).__name__}: {' '.join(text.split())[:1000]}"


def run_bronze(
    spark: SparkSession,
    months: List[str],
    raw_root: str,
    catalog: str = "lakehouse",
    table: str = "bronze.citibike_trips",
) -> Dict[str, str]:
    """Process each month independently; returns {month: error} for failed months."""
    clean_catalog = _sanitize_identifier(catalog, "lakehouse").split(".")[0] or "lakehouse"
    clean_table = _sanitize_identifier(table, "bronze.citibike_trips")
    if "." not in clean_table:
        clean_table = f"bronze.{clean_table}"
    full_table = f"{clean_catalog}.{clean_table}"
    # Parse every column of every record, so FAILFAST sees each malformed record.
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    ensure_table(spark, full_table)

    ingested_at = datetime.now(timezone.utc).isoformat()
    failures: Dict[str, str] = {}
    for ym in months:
        try:
            run_month(spark, ym, raw_root, full_table, ingested_at)
        except MonthFailure as exc:
            failures[ym] = f"{exc.stage}: {describe_error(exc.cause)}"
            print(f"[{ym}] {FAILURE_MESSAGES[exc.stage]} ({full_table}): {failures[ym]}", flush=True)
    return failures


def create_spark_session(app_name: str = "citibike-trips-bronze") -> SparkSession:
    default_tmp = "D:/CitibikeTmp" if os.name == "nt" else "/tmp"
    local_tmp = (os.environ.get("TMP_DIR") or "").strip() or default_tmp
    os.makedirs(local_tmp, exist_ok=True)
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.local.dir", local_tmp)
        .config("spark.sql.iceberg.check-ordering", "false")
        # collect() hands rows to Python over a local socket; the default 15s is too short
        # on a machine that is swapping, and fails a finished job (CANNOT_OPEN_SOCKET).
        .config("spark.python.authenticate.socketTimeout", "10m")
        .getOrCreate()
    )


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build Citi Bike Bronze Iceberg table from staged CSVs.")
    parser.add_argument("--start-month", default=os.environ.get("TRIP_START_MONTH", "2026-01"))
    parser.add_argument("--end-month", default=os.environ.get("TRIP_END_MONTH", "2026-01"))
    parser.add_argument("--catalog", default=os.environ.get("ICEBERG_CATALOG", "lakehouse"))
    parser.add_argument("--table", default=os.environ.get("ICEBERG_BRONZE_TABLE", "bronze.citibike_trips"))
    parser.add_argument("--raw-root", default=os.environ.get("TRIP_RAW_ROOT")
                        or f"s3a://{os.environ.get('RAW_BUCKET', 'raw')}")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    months = iter_months(args.start_month, args.end_month)
    spark = create_spark_session()
    try:
        failures = run_bronze(spark, months, args.raw_root.rstrip("/"), args.catalog, args.table)
    finally:
        spark.stop()
    if failures:
        print(f"FAILED {len(failures)}/{len(months)} months: {', '.join(sorted(failures))}", flush=True)
        return 1
    print(f"OK: {len(months)} months ({months[0]} .. {months[-1]})", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
