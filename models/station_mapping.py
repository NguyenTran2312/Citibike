"""Prepare a raw-bound, immutable GBFS poll for dbt mapping/history.

Reads only Silver and raw storage. dbt alone writes its configured target schema.
Run as: python -m models.station_mapping build [dbt options].
"""
import argparse
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

MAX_RAW_BYTES = 32 * 1024 * 1024
MAX_STATIONS = 20000


class IncompletePollError(ValueError):
    """No proof that the selected poll is fully present in the pinned Silver."""


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise IncompletePollError("invalid catalog/schema identifier")
    return value


def sql_string(value):
    return "'" + value.replace("'", "''") + "'"


def instant(value):
    if isinstance(value, datetime):
        result = value
    else:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise IncompletePollError("collected_at must have a timezone")
    return result.astimezone(timezone.utc)


def raw_inventory(raw_bytes, poll_id, collected_at):
    """Validate the existing poller's archived envelope; do not guess by count."""
    if len(raw_bytes) > MAX_RAW_BYTES:
        raise IncompletePollError("raw poll exceeds bounded input size")
    try:
        raw = json.loads(raw_bytes)
        if raw["poll_id"] != poll_id or instant(raw["collected_at"]) != instant(collected_at):
            raise IncompletePollError("raw envelope does not identify the selected poll")
        rows = raw["payload"]["data"]["stations"]
        if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_STATIONS:
            raise IncompletePollError("raw station inventory is empty or invalid")
        ids = [row["station_id"] for row in rows]
        if any(not isinstance(s, str) or not s.strip() for s in ids):
            raise IncompletePollError("raw station IDs must be nonempty strings")
        if len(set(ids)) != len(ids):
            raise IncompletePollError("raw station inventory has duplicate IDs")
        return sorted(ids)
    except (KeyError, TypeError, UnicodeError, json.JSONDecodeError) as exc:
        raise IncompletePollError("invalid archived station_information envelope") from exc


def proof_for_poll(raw_bytes, snapshot_id, poll_id, collected_at, observed, raw_key):
    if (not re.fullmatch(r"[0-9]{1,19}", str(snapshot_id))
            or not 0 < int(snapshot_id) <= 9223372036854775807):
        raise IncompletePollError("Silver snapshot is absent or invalid")
    if not isinstance(poll_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", poll_id):
        raise IncompletePollError("unsafe poll ID")
    stamp = instant(collected_at)
    expected = raw_inventory(raw_bytes, poll_id, stamp)
    actual = [row[0] for row in observed]
    if (len(actual) != len(expected) or len(set(actual)) != len(actual)
            or set(actual) != set(expected)
            or any(instant(row[1]) != stamp for row in observed)):
        raise IncompletePollError("selected poll is not exactly its archived station inventory")
    return {"version": 1, "snapshot_id": str(snapshot_id), "poll_id": poll_id,
            "collected_at": stamp.strftime("%Y-%m-%d %H:%M:%S.%f UTC"),
            "station_ids": expected, "raw_key": raw_key,
            "raw_sha256": hashlib.sha256(raw_bytes).hexdigest()}


def prepare_poll_proof(connection, s3, bucket="raw", catalog="iceberg", schema="silver"):
    catalog, schema = identifier(catalog), identifier(schema)
    table = f'{catalog}.{schema}.gbfs_station_information'
    cursor = connection.cursor()
    try:
        cursor.execute(f'SELECT snapshot_id FROM {catalog}.{schema}."gbfs_station_information$refs" WHERE name = \'main\'')
        refs = cursor.fetchall()
        if len(refs) != 1:
            raise IncompletePollError("Silver main snapshot is unavailable")
        snapshot_id = refs[0][0]
        if not re.fullmatch(r"[0-9]{1,19}", str(snapshot_id)) or int(snapshot_id) <= 0:
            raise IncompletePollError("Silver snapshot is invalid")
        pinned = f"{table} FOR VERSION AS OF {int(snapshot_id)}"
        cursor.execute(f"SELECT poll_id, to_iso8601(max(collected_at)) FROM {pinned} "
                       "GROUP BY poll_id ORDER BY max(collected_at) DESC, poll_id DESC LIMIT 1")
        polls = cursor.fetchall()
        if len(polls) != 1:
            raise IncompletePollError("Silver has no station_information poll")
        poll_id, collected_at = polls[0]
        if not isinstance(poll_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", poll_id):
            raise IncompletePollError("unsafe poll ID")
        date = instant(collected_at).strftime("%Y-%m-%d")
        key = f"gbfs/station_information/date={date}/{poll_id}/raw.json"
        response = s3.get_object(Bucket=bucket, Key=key)
        body = response["Body"]
        try:
            raw = body.read(MAX_RAW_BYTES + 1)
        finally:
            body.close()
        cursor.execute(f"SELECT station_id, to_iso8601(collected_at) FROM {pinned} "
                       f"WHERE poll_id = {sql_string(poll_id)} LIMIT {MAX_STATIONS + 1}")
        observed = cursor.fetchall()
        return proof_for_poll(raw, snapshot_id, poll_id, collected_at, observed, key)
    finally:
        cursor.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "run", "snapshot", "test", "compile"))
    parser.add_argument("--catalog", default=os.getenv("TRINO_CATALOG", "iceberg"))
    parser.add_argument("--silver-schema", default="silver")
    parser.add_argument("--project-dir", default=str(Path(__file__).parent / "dbt"))
    parser.add_argument("--vars", default="{}", help="Additional JSON dbt variables; proof is always generated here")
    args, extra = parser.parse_known_args(argv)
    connection = s3 = None
    try:
        import boto3
        import trino
        from botocore.config import Config
        from dbt.cli.main import dbtRunner
        variables = json.loads(args.vars)
        if not isinstance(variables, dict):
            raise IncompletePollError("--vars must be a JSON object")
        connection = trino.dbapi.connect(
            host=os.getenv("TRINO_HOST", "trino"), port=int(os.getenv("TRINO_PORT", "8080")),
            user=os.getenv("TRINO_USER", "citibike-mapping"), catalog=args.catalog,
            http_scheme=os.getenv("TRINO_HTTP_SCHEME", "http"), request_timeout=30)
        s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"],
                          config=Config(connect_timeout=5, read_timeout=15,
                                        retries={"total_max_attempts": 3},
                                        s3={"addressing_style": "path"}))
        proof = prepare_poll_proof(connection, s3, os.getenv("RAW_BUCKET", "raw"),
                                   args.catalog, args.silver_schema)
        variables.update(silver_schema=args.silver_schema, silver_catalog=args.catalog,
                         station_information_poll_proof=proof)
        # In-process invocation avoids OS argv limits for the full station inventory.
        result = dbtRunner().invoke([args.action, "--project-dir", args.project_dir, *extra,
                                     "--vars", json.dumps(variables)])
        return 0 if result.success else 1
    except Exception as exc:
        print(f"MAPPING_REFUSED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        if connection is not None:
            connection.close()
        if s3 is not None:
            s3.close()


if __name__ == "__main__":
    sys.exit(main())
