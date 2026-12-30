"""Thin AIR02 commit-receipt and bound-Silver entrypoints (Python 3.8).

The launcher supplies the single-writer boundary. These observations prove the
commit edge while its owned Spark driver is still active; they are not a lock.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import uuid

from batch.jobs import trips_bronze
from batch.jobs import trips_silver
from batch.utils.source_provenance import (
    ARCHIVE_KEY, GENERATION_KEY, MONTH_KEY, check_source_identity,
)

BRONZE = "lakehouse.bronze.citibike_trips"
RECEIPT_PREFIX = "AIR02_BRONZE_RECEIPT "


def _month(value):
    if not isinstance(value, str) or not re.fullmatch(r"2026-(?:0[1-9]|1[0-2])", value):
        raise ValueError("AIR02 month must be 2026-01 through 2026-12")
    return value


def _snapshot_id(value, nullable=False):
    # Only observations of an absent B0/parent normalize the legacy -1 sentinel.
    if value is None or (type(value) is int and value == -1) or (type(value) is str and value == "-1"):
        if nullable:
            return None
        raise ValueError("Bronze snapshot is absent or unknown")
    if type(value) is int:
        number = value
    elif type(value) is str and len(value) <= 19 and re.fullmatch(r"(?:0|[1-9][0-9]*)", value):
        number = int(value)
    else:
        raise ValueError("Bronze snapshot must be an integer or canonical unsigned decimal string")
    if not 0 <= number <= 9223372036854775807:
        raise ValueError("Bronze snapshot is outside nonnegative signed 64-bit range")
    return str(number)


def _observe_bronze(spark):
    """Refresh the actual Iceberg table; never query REST metadata SQL tables.

    Spark3Util returns BaseTable. Its operations/current TableMetadata exposes the
    persistent UUID; refs() and Snapshot expose the branch and commit edge.
    Unknown/unavailable metadata propagates as a contract failure.
    """
    jvm = spark.sparkContext._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, BRONZE)
    table.refresh()
    table_uuid = str(table.operations().current().uuid())
    if str(uuid.UUID(table_uuid)) != table_uuid:
        raise RuntimeError("Bronze table UUID is unavailable or malformed")
    snapshot = table.currentSnapshot()
    main = table.refs().get("main")
    if main is not None and not main.isBranch():
        raise RuntimeError("Bronze main ref is not a branch")
    head = _snapshot_id(snapshot.snapshotId(), nullable=True) if snapshot is not None else None
    main_id = _snapshot_id(main.snapshotId()) if main is not None else None
    if head != main_id:
        raise RuntimeError("Bronze current snapshot and main ref disagree")
    result = {"table_uuid": table_uuid, "ref": "main", "snapshot_id": head,
              "main_snapshot_id": main_id, "parent_snapshot_id": None,
              "operation": None, "month": None, "archive_sha256": None,
              "staging_generation": None}
    if snapshot is not None:
        summary = snapshot.summary()
        result.update(
            parent_snapshot_id=_snapshot_id(snapshot.parentId(), nullable=True),
            operation=str(snapshot.operation()), month=summary.get(MONTH_KEY),
            archive_sha256=summary.get(ARCHIVE_KEY),
            staging_generation=summary.get(GENERATION_KEY))
    return result


def bronze_receipt(spark, month, raw_root, job_id, execution_id):
    month = _month(month)
    if not isinstance(job_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", job_id):
        raise ValueError("CITIBIKE_JOB_ID is missing or invalid")
    if not isinstance(execution_id, str) or str(uuid.UUID(execution_id)) != execution_id:
        raise ValueError("AIR02_EXECUTION_ID must be a canonical UUID")
    trips_bronze.ensure_table(spark, BRONZE)
    before = _observe_bronze(spark)
    manifest = trips_bronze.load_manifest(spark, raw_root, month)
    archive = manifest.get("sha256")
    generation = manifest.get("generation")
    if not isinstance(archive, str) or not re.fullmatch(r"[0-9a-f]{64}", archive):
        raise ValueError("ready manifest archive SHA-256 is missing or invalid")
    if not isinstance(generation, str) or not generation:
        raise ValueError("ready manifest staging generation is missing")
    check_source_identity(month, {MONTH_KEY: month, ARCHIVE_KEY: archive,
                                  GENERATION_KEY: generation}, manifest)
    failures = trips_bronze.run_bronze(
        spark, [month], raw_root, "lakehouse", "bronze.citibike_trips")
    if not isinstance(failures, dict) or failures:
        raise RuntimeError("Bronze failed; commit may have occurred: {!r}".format(failures))
    after = _observe_bronze(spark)
    head = after["snapshot_id"]
    if head is None or head == before["snapshot_id"]:
        raise RuntimeError("Bronze did not prove a new snapshot; commit may have occurred")
    if (after["table_uuid"] != before["table_uuid"]
            or before["ref"] != "main" or after["ref"] != "main"
            or before["main_snapshot_id"] != before["snapshot_id"]
            or after["main_snapshot_id"] != head
            or after["parent_snapshot_id"] != before["snapshot_id"]
            or after["operation"] != "overwrite"
            or after["month"] != month
            or after["archive_sha256"] != archive
            or after["staging_generation"] != generation):
        raise RuntimeError("Bronze commit identity/edge proof failed; commit may have occurred")
    return {
        "receipt_version": 2, "job_id": job_id, "execution_id": execution_id,
        "month": month, "table": BRONZE, "table_uuid": after["table_uuid"],
        "ref": "main", "before_snapshot_id": before["snapshot_id"],
        "snapshot_id": head, "parent_snapshot_id": after["parent_snapshot_id"],
        "operation": after["operation"], "archive_sha256": archive,
        "staging_generation": generation,
    }


def run_bound_silver(spark, raw_root, expected_bronze_id):
    expected = _snapshot_id(expected_bronze_id)
    trips_silver.configure(spark)
    current = _observe_bronze(spark)
    if current["snapshot_id"] != expected:
        raise RuntimeError("Bronze snapshot differs from expected receipt; Silver not published")
    stats = trips_silver.run_silver(spark, raw_root)
    if _snapshot_id(stats.get("bronze_snapshot_id")) != expected:
        raise RuntimeError("Silver returned a different Bronze snapshot; publication is unverified")
    return stats


def main(argv=None):
    parser = argparse.ArgumentParser(description="Fixed AIR02 Batch adapters")
    parser.add_argument("mode", choices=("bronze", "silver"))
    args = parser.parse_args(argv)
    spark = None
    try:
        # Only Bronze is a single-month writer. Silver processes the full
        # pinned Bronze union; the inherited Bronze month range is irrelevant.
        if args.mode == "bronze":
            start = _month(os.environ.get("TRIP_START_MONTH", "2026-01"))
            end = _month(os.environ.get("TRIP_END_MONTH", "2026-01"))
            if start != end:
                raise ValueError("AIR02 requires exactly one month")
        raw_root = (os.environ.get("TRIP_RAW_ROOT") or "s3a://raw").rstrip("/")
        runtime_guard = None
        if os.environ.get("AIR02_RUNTIME_GUARD") == "1":
            try:
                from airflow_jobs import air02_runtime as runtime_guard
            except ImportError:
                from infra.airflow.jobs import air02_runtime as runtime_guard
            runtime_guard.preflight()
        spark = trips_bronze.create_spark_session("citibike-trips-air02-" + args.mode)
        if runtime_guard is not None:
            runtime_guard.guard_spark(spark)
        if args.mode == "bronze":
            receipt = bronze_receipt(spark, start, raw_root,
                                     os.environ.get("CITIBIKE_JOB_ID"),
                                     os.environ.get("AIR02_EXECUTION_ID"))
            print(RECEIPT_PREFIX + json.dumps(receipt, sort_keys=True), flush=True)
        else:
            stats = run_bound_silver(spark, raw_root, os.environ.get("AIR02_EXPECTED_BRONZE_ID"))
            print("OK: " + json.dumps(stats), flush=True)
        return 0
    except Exception as exc:
        print("AIR02 {} failed (Bronze may have committed): {}".format(
            args.mode, trips_bronze.describe_error(exc)), flush=True)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
