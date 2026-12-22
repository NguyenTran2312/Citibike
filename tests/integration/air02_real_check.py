"""Distributed AIR-02 real-data capture/comparison; Python 3.8 compatible.

Only fixed Iceberg tables and validated snapshot IDs are read. Business rows stay
in Spark. The only collected rows are at most eleven Bronze month aggregates,
where the eleventh is a fail-closed out-of-scope/too-many-months control.
This utility neither writes business data nor starts services.
"""
import argparse
import datetime as dt
import json
import os
import re
import sys
import uuid
from pathlib import Path

MAX_METADATA_BYTES = 65536
BRONZE = "lakehouse.bronze.citibike_trips"
SILVER = "lakehouse.silver.trips"
AUDIT = "lakehouse.silver.trips_conflict_audit"
TABLES = (BRONZE, SILVER, AUDIT)
DROP_ONLY = {BRONZE: "ingested_at", SILVER: "silver_processed_at", AUDIT: "detected_at"}
MONTHS = tuple("2026-%02d" % value for value in range(1, 11))
PREFIX = "AIR02_REAL_CHECK "


class RealCheckError(ValueError):
    """A version, schema, publication mark or metadata contract is unprovable."""


def _need(condition, message):
    if not condition:
        raise RealCheckError(message)


def _snapshot_id(value):
    _need(type(value) is str and re.fullmatch(r"(?:0|[1-9][0-9]*)", value),
          "snapshot IDs must be unsigned decimal strings")
    _need(len(value) <= 19 and int(value) <= 9223372036854775807,
          "snapshot ID outside signed 64-bit range")
    return value


def _count(value):
    _need(type(value) is int and 0 <= value <= 9223372036854775807,
          "invalid nonnegative row count")
    return value


def _uuid(value):
    _need(type(value) is str, "table UUID must be text")
    try:
        _need(str(uuid.UUID(value)) == value, "table UUID is not canonical")
    except (ValueError, AttributeError) as exc:
        raise RealCheckError("invalid table UUID") from exc
    return value


def _json_bytes(value):
    try:
        data = json.dumps(value, sort_keys=True, ensure_ascii=False,
                          separators=(",", ":"), allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise RealCheckError("metadata is not strict UTF-8 JSON") from exc
    _need(len(data) <= MAX_METADATA_BYTES, "metadata exceeds 64 KiB")
    return data


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _need(key not in result, "duplicate metadata JSON key")
        result[key] = value
    return result


def _read(path):
    # read(n) bounds allocation even if a caller points at an unexpectedly large file.
    with Path(path).open("rb") as stream:
        data = stream.read(MAX_METADATA_BYTES + 1)
    _need(len(data) <= MAX_METADATA_BYTES, "metadata input exceeds 64 KiB")
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_pairs,
                           parse_constant=lambda value: (_ for _ in ()).throw(
                               RealCheckError("nonfinite metadata JSON")))
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise RealCheckError("invalid capture metadata JSON") from exc
    return _validate_capture(value)


def _write(path, value):
    data = _json_bytes(value)
    # Metadata output is the sole filesystem mutation; caller owns the destination.
    target = Path(path)
    temporary = target.with_name(target.name + ".tmp." + uuid.uuid4().hex)
    try:
        with temporary.open("xb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(target)
    finally:
        if temporary.exists():
            temporary.unlink()


def _table(spark, name):
    _need(name in TABLES, "table is not allowlisted")
    table = spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, name)
    table.refresh()
    return table


def _observe(spark, name):
    table = _table(spark, name)
    current = table.currentSnapshot()
    main = table.refs().get("main")
    _need(current is not None and main is not None and main.isBranch(),
          name + " has no known main data snapshot")
    snapshot = _snapshot_id(str(current.snapshotId()))
    _need(snapshot == _snapshot_id(str(main.snapshotId())), name + " main/current disagree")
    value = {"table_uuid": _uuid(str(table.operations().current().uuid())),
             "snapshot_id": snapshot}
    if name != BRONZE:
        value["publication"] = _marks(current, name)
    return value


def _marks(snapshot, name):
    summary = snapshot.summary()
    run = summary.get("citibike.silver-run-id")
    _need(type(run) is str and re.fullmatch(r"[0-9a-f]{32}", run),
          name + " has no accepted Silver run ID")
    step = summary.get("citibike.silver-publish-step")
    _need(step == ("1/2" if name == AUDIT else "2/2"), name + " publish step is invalid")
    return {"run_id": run,
            "bronze_snapshot_id": _snapshot_id(str(summary.get("citibike.bronze-snapshot-id"))),
            "publish_step": step}


def _expected_schema(name):
    from batch.jobs.trips_bronze import BRONZE_COLUMNS
    from batch.jobs.trips_silver import AUDIT_SCHEMA, SILVER_SCHEMA
    if name == BRONZE:
        return [(column, "string", True) for column in BRONZE_COLUMNS]
    return [(column, kind, True) for column, kind in
            (SILVER_SCHEMA if name == SILVER else AUDIT_SCHEMA)]


def _frame(spark, name, record):
    table = _table(spark, name)
    _need(_uuid(str(table.operations().current().uuid())) == record["table_uuid"],
          name + " table was replaced")
    snapshot = table.snapshot(int(_snapshot_id(record["snapshot_id"])))
    _need(snapshot is not None, name + " pinned snapshot is missing/expired")
    if name != BRONZE:
        _need(_marks(snapshot, name) == record["publication"],
              name + " captured publication differs from pinned snapshot summary")
    # Same pinned read as trips_silver.prepare: the REST catalog rejects the path-based
    # "snapshot-id" reader option. Name is allowlisted, the ID is a validated decimal.
    frame = spark.sql("SELECT * FROM " + name + " VERSION AS OF " + _snapshot_id(record["snapshot_id"]))
    actual = [(field.name, field.dataType.simpleString(), field.nullable)
              for field in frame.schema.fields]
    _need(actual == _expected_schema(name), name + " has an unknown schema")
    if "schema" in record:
        _need(frame.schema.jsonValue() == record["schema"], name + " pinned schema differs from capture")
    return frame


def _month_counts(frame):
    rows = frame.groupBy("source_month").count().limit(11).collect()
    _need(len(rows) <= 10, "Bronze exceeds ten scoped months")
    counts = {}
    for row in rows:
        month = row["source_month"]
        _need(type(month) is str and month in MONTHS, "Bronze contains an unknown/out-of-scope month")
        counts[month] = _count(row["count"])
    return counts


def _publication(tables):
    bronze_id = tables[BRONZE]["snapshot_id"]
    silver = tables[SILVER]["publication"]
    audit = tables[AUDIT]["publication"]
    _need(silver["run_id"] == audit["run_id"], "Silver/audit publication is not COMPLETE")
    _need(silver["bronze_snapshot_id"] == audit["bronze_snapshot_id"] == bronze_id,
          "publication does not use the captured Bronze snapshot")


def _validate_capture(value):
    _need(type(value) is dict and set(value) ==
          {"contract_version", "kind", "verdict", "captured_at", "tables"}, "invalid capture fields")
    _need(type(value["contract_version"]) is int and value["contract_version"] == 1,
          "unknown capture contract version")
    _need(value["kind"] == "capture" and value["verdict"] == "PASS", "not a successful capture")
    stamp = value["captured_at"]
    _need(type(stamp) is str and re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?\+00:00", stamp),
        "capture timestamp must be UTC")
    try:
        dt.datetime.fromisoformat(stamp)
    except ValueError as exc:
        raise RealCheckError("invalid capture timestamp") from exc
    tables = value["tables"]
    _need(type(tables) is dict and set(tables) == set(TABLES), "capture must contain exactly three fixed tables")
    for name in TABLES:
        record = tables[name]
        extra = {"source_month_counts"} if name == BRONZE else {"publication"}
        _need(type(record) is dict and set(record) ==
              {"table_uuid", "snapshot_id", "row_count", "schema", "business_columns"} | extra,
              "invalid captured table fields")
        _uuid(record["table_uuid"])
        _snapshot_id(record["snapshot_id"])
        _count(record["row_count"])
        _need(type(record["schema"]) is dict, "invalid captured schema")
        expected_columns = [column for column, _, _ in _expected_schema(name)
                            if column != DROP_ONLY[name]]
        _need(record["business_columns"] == expected_columns, "business projection was changed")
        if name == BRONZE:
            counts = record["source_month_counts"]
            _need(type(counts) is dict and len(counts) <= 10, "invalid month counts")
            for month, count in counts.items():
                _need(month in MONTHS, "out-of-scope captured month")
                _count(count)
            _need(sum(counts.values()) == record["row_count"], "month counts do not reconcile")
        else:
            marks = record["publication"]
            _need(type(marks) is dict and set(marks) ==
                  {"run_id", "bronze_snapshot_id", "publish_step"}, "invalid publication fields")
            _need(type(marks["run_id"]) is str and re.fullmatch(r"[0-9a-f]{32}", marks["run_id"]),
                  "invalid publication run ID")
            _snapshot_id(marks["bronze_snapshot_id"])
            _need(marks["publish_step"] == ("1/2" if name == AUDIT else "2/2"), "invalid publish step")
    _publication(tables)
    _json_bytes(value)
    return value


def capture(spark):
    """Capture small metadata from three pinned versions; reject concurrent head changes."""
    before = {name: _observe(spark, name) for name in TABLES}
    _publication(before)
    records = {}
    for name in TABLES:
        record = dict(before[name])
        frame = _frame(spark, name, record)
        record.update(row_count=_count(frame.count()), schema=frame.schema.jsonValue(),
                      business_columns=[column for column in frame.columns if column != DROP_ONLY[name]])
        if name == BRONZE:
            record["source_month_counts"] = _month_counts(frame)
        records[name] = record
    after = {name: _observe(spark, name) for name in TABLES}
    _need(before == after, "current table refs changed during capture")
    value = {"contract_version": 1, "kind": "capture", "verdict": "PASS",
             "captured_at": dt.datetime.now(dt.timezone.utc).isoformat(), "tables": records}
    return _validate_capture(value)


def _require_ancestor(spark, name, before_id, after_id):
    """Prove chronology through actual Iceberg parents, never timestamps."""
    table = _table(spark, name)
    cursor = _snapshot_id(after_id)
    wanted = _snapshot_id(before_id)
    seen = set()
    while cursor != wanted:
        _need(cursor not in seen and len(seen) < 100000,
              name + " ancestry is cyclic or exceeds the supported metadata bound")
        seen.add(cursor)
        snapshot = table.snapshot(int(cursor))
        _need(snapshot is not None, name + " ancestry snapshot is missing/expired")
        parent = snapshot.parentId()
        _need(parent is not None, name + " AFTER is not descended from BEFORE")
        cursor = _snapshot_id(str(parent))
    _need(table.snapshot(int(wanted)) is not None, name + " BEFORE ancestor is missing/expired")
    return len(seen)


def _require_current_after(spark, after):
    heads = {name: _observe(spark, name) for name in TABLES}
    _publication(heads)
    for name in TABLES:
        expected = {key: after["tables"][name][key] for key in
                    (("table_uuid", "snapshot_id") if name == BRONZE else
                     ("table_uuid", "snapshot_id", "publication"))}
        _need(heads[name] == expected, name + " AFTER capture is not the current main publication")
    return heads


def compare_snapshots(spark, before, after):
    """Compare full business multisets with distributed, two-way exceptAll counts.

    Capture identities stay in the lineage report. They are never business columns.
    A rerun requires fresh snapshots and a fresh Silver publication run ID.
    """
    before = _validate_capture(before)
    after = _validate_capture(after)
    initial_heads = _require_current_after(spark, after)
    lineage = {}
    reports = {}
    for name in TABLES:
        left_meta, right_meta = before["tables"][name], after["tables"][name]
        _need(left_meta["table_uuid"] == right_meta["table_uuid"], name + " table UUID changed")
        _need(left_meta["schema"] == right_meta["schema"], name + " schema changed")
        parent_edges = _require_ancestor(
            spark, name, left_meta["snapshot_id"], right_meta["snapshot_id"])
        left, right = _frame(spark, name, left_meta), _frame(spark, name, right_meta)
        _need(left.count() == left_meta["row_count"] and right.count() == right_meta["row_count"],
              name + " capture count does not match pinned data")
        if name == BRONZE:
            _need(_month_counts(left) == left_meta["source_month_counts"] and
                  _month_counts(right) == right_meta["source_month_counts"], "captured month counts differ")
        columns = left_meta["business_columns"]
        left_business, right_business = left.select(*columns), right.select(*columns)
        removed = _count(left_business.exceptAll(right_business).count())
        added = _count(right_business.exceptAll(left_business).count())
        changed = left_meta["snapshot_id"] != right_meta["snapshot_id"]
        lineage[name] = {"table_uuid": left_meta["table_uuid"],
                         "before_snapshot_id": left_meta["snapshot_id"],
                         "after_snapshot_id": right_meta["snapshot_id"], "snapshot_changed": changed,
                         "ancestor_parent_edges": parent_edges}
        reports[name] = {"before_count": left_meta["row_count"], "after_count": right_meta["row_count"],
                         "before_minus_after": removed, "after_minus_before": added,
                         "business_columns": columns}
    final_heads = _require_current_after(spark, after)
    _need(initial_heads == final_heads, "current table refs changed during comparison")
    fresh_run = (before["tables"][SILVER]["publication"]["run_id"] !=
                 after["tables"][SILVER]["publication"]["run_id"])
    passed = (fresh_run and all(value["snapshot_changed"] for value in lineage.values()) and
              all(value["before_minus_after"] == value["after_minus_before"] == 0
                  for value in reports.values()))
    value = {"contract_version": 1, "kind": "compare", "verdict": "PASS" if passed else "FAIL",
             "tables": reports, "lineage": lineage, "silver_run_changed": fresh_run}
    _json_bytes(value)
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    grab = sub.add_parser("capture")
    grab.add_argument("--output", required=True)
    compare = sub.add_parser("compare")
    compare.add_argument("--before", required=True)
    compare.add_argument("--after", required=True)
    compare.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    spark = None
    try:
        # Validate both bounded metadata inputs before creating any Spark session.
        prior, later = (_read(args.before), _read(args.after)) if args.command == "compare" else (None, None)
        from batch.jobs.trips_bronze import create_spark_session
        spark = create_spark_session("citibike-air02-real-check")
        result = capture(spark) if args.command == "capture" else compare_snapshots(spark, prior, later)
    except Exception as exc:
        # Exception text can contain SQL/catalog URLs or rows; emit only its type.
        result = {"contract_version": 1, "kind": args.command, "verdict": "ERROR",
                  "error_type": type(exc).__name__}
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception as exc:
                result = {"contract_version": 1, "kind": args.command, "verdict": "ERROR",
                          "error_type": type(exc).__name__}
    try:
        _write(args.output, result)
    except Exception as exc:
        result = {"contract_version": 1, "kind": args.command, "verdict": "ERROR",
                  "error_type": type(exc).__name__}
    # Emit after Spark shutdown and metadata persistence: no provisional PASS line.
    print(PREFIX + _json_bytes(result).decode("utf-8"), flush=True)
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
