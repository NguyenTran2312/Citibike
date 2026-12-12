"""Independent fixture oracle: no Spark or production transform imports."""
import hashlib
import json
import re
from collections import Counter
from datetime import datetime, timezone


def _instant(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        value = datetime.fromtimestamp(value, timezone.utc)
    elif isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def instant(value):
    try:
        return _instant(value)
    except (ValueError, TypeError, AttributeError, OverflowError, OSError) as error:
        raise AssertionError("invalid timestamp in oracle input/capture") from error


def canonical(row):
    return json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(rows):
    return hashlib.sha256("\n".join(sorted(map(canonical, rows))).encode()).hexdigest()


STATUS_FIELDS = ("station_id", "poll_id", "num_bikes_available", "num_docks_available",
                 "is_installed", "is_renting", "is_returning", "vehicle_types_available",
                 "schema_version")
INFORMATION_FIELDS = ("station_id", "poll_id", "name", "short_name", "lat", "lon", "capacity",
                      "region_id", "is_virtual_station", "is_charging", "rental_uris")


def expected_silver(events, feed):
    winners = {}
    for event in sorted(events, key=lambda e: (e["partition"], e["offset"])):
        if not event["valid"]:
            continue
        message = json.loads(event["raw"])
        key = message["station_id"], message["poll_id"]
        if key in winners:
            continue
        fields = STATUS_FIELDS if feed == "status" else INFORMATION_FIELDS
        row = {field: message.get(field) for field in fields}
        row.update(collected_at=instant(message["collected_at"]),
                   last_updated=instant(message["last_updated"]),
                   kafka_partition=event["partition"], kafka_offset=event["offset"])
        if feed == "status":
            row["last_reported"] = instant(message["last_reported"])
        elif row["rental_uris"] is not None:
            row["rental_uris"] = {k: row["rental_uris"].get(k) for k in ("android", "ios", "web")}
        winners[key] = row
    return list(winners.values())


def _fixture_bronze(event, feed):
    """Expected materialized fields come from inputs, never from either sink.

    Historical fixtures have two explicitly identifiable invalid inputs: malformed
    JSON and a negative stock/out-of-range latitude. New fixtures may label the
    expected error class/diagnostic fields before publication.
    """
    raw = event["raw"]
    try:
        message = json.loads(raw)
    except (ValueError, TypeError):
        message = None
        parsed = False
    else:
        parsed = True
    obj = message if isinstance(message, dict) else {}
    materialized = {k: obj.get(k) for k in ("station_id", "poll_id", "collected_at")}
    try:
        materialized["collected_at"] = instant(materialized["collected_at"])
    except AssertionError:
        assert not event["valid"], "valid fixture has an invalid collected_at"
        materialized["collected_at"] = None
    fields = list(event.get("diagnostic_fields", []))
    if event["valid"]:
        error = None
    elif not parsed:
        error = "PARSE_ERROR"
    elif not isinstance(message, dict):
        error = "SCHEMA_ERROR"
    else:
        error = event.get("expected_error_type", "VALIDATION_ERROR")
        if not fields:
            if feed == "status" and isinstance(obj.get("num_bikes_available"), (int, float)) and obj["num_bikes_available"] < 0:
                fields = ["num_bikes_available"]
            elif feed == "information" and isinstance(obj.get("lat"), (int, float)) and not -90 <= obj["lat"] <= 90:
                fields = ["lat"]
    if not event["valid"] and event.get("expected_error_type") is not None:
        assert event["expected_error_type"] == error, "inconsistent invalid fixture classification"
    assert error in (None, "PARSE_ERROR", "SCHEMA_ERROR", "VALIDATION_ERROR")
    if error == "VALIDATION_ERROR":
        assert fields, "invalid fixture needs independently specified diagnostic_fields"
    return materialized, error, fields


def _diagnostic(message, error, fields, raw):
    if error is None:
        assert message is None, "valid Bronze row must have NULL dq_error_message"
        return
    assert isinstance(message, str) and message.strip(), "invalid Bronze row needs a diagnostic"
    words = set(re.findall(r"[a-z_]+", message.lower()))
    if error == "PARSE_ERROR":
        assert ("empty" in words if not raw or not raw.strip() else "json" in words), "parse diagnostic must identify its cause"
    elif error == "SCHEMA_ERROR":
        assert words & {"schema", "type", "object"}, "schema diagnostic must identify its cause"
    else:
        assert all(field.lower() in words for field in fields), "validation diagnostic must identify the offending fixture fields"
        assert words - {field.lower() for field in fields}, "validation diagnostic must describe a problem, not just name a field"


def _position(event):
    return event["topic"], event["partition"], event["offset"], instant(event["timestamp_ms"] / 1000)


def _validated_bronze(events, bronze, feed):
    expected, actual, observed = [], [], {}
    fixtures = {_position(event): event for event in events}
    assert len(fixtures) == len(events), "producer receipts repeat a Kafka occurrence"
    for event in events:
        business, error, _ = _fixture_bronze(event, feed)
        expected.append({"kafka_topic": event["topic"], "kafka_partition": event["partition"],
                         "kafka_offset": event["offset"], "kafka_key": event["key"],
                         "kafka_timestamp": instant(event["timestamp_ms"] / 1000),
                         "raw_value": event["raw"], "dq_is_valid": event["valid"],
                         "dq_error_type": error, **business})
    for row in bronze:
        required = set(expected[0]) | {"dq_error_message", "ingested_at"} if expected else set()
        assert required.issubset(row), "Bronze materialized/diagnostic columns missing"
        item = {k: row[k] for k in expected[0]} if expected else dict(row)
        for field in ("kafka_timestamp", "collected_at"):
            if field in item:
                item[field] = instant(item[field])
        position = item.get("kafka_topic"), item.get("kafka_partition"), item.get("kafka_offset"), item.get("kafka_timestamp")
        assert position in fixtures, "Bronze unknown Kafka occurrence"
        event = fixtures[position]
        _, error, fields = _fixture_bronze(event, feed)
        _diagnostic(row["dq_error_message"], error, fields, event["raw"])
        assert row["ingested_at"] is not None, "Bronze source ingestion clock missing"
        observed[position] = instant(row["ingested_at"])
        actual.append(item)
    if Counter(map(canonical, actual)) != Counter(map(canonical, expected)):
        raise AssertionError("Bronze source occurrence/business/diagnostic mismatch (missing, duplicate or changed)")
    return actual, observed


def reconcile_bronze(events, bronze, feed):
    actual, _ = _validated_bronze(events, bronze, feed)
    return {"bronze_rows": len(bronze), "bronze_sha256": digest(actual), "status": "PASS"}


def reconcile(events, bronze, silver, feed):
    """Compare every source occurrence and full meaningful Silver payload/lineage.

    `valid` is a fixture label, not a prediction by the production validator.
    No fixed processing timestamp is predicted. Silver's observed ingestion clock
    must match the Bronze occurrence selected independently from producer receipts.
    """
    actual_bronze, ingestion = _validated_bronze(events, bronze, feed)
    expected = expected_silver(events, feed)
    winners = {}
    for event in sorted(events, key=lambda e: (e["partition"], e["offset"])):
        if event["valid"]:
            message = json.loads(event["raw"])
            winners.setdefault((message["station_id"], message["poll_id"]), _position(event))
    for row in expected:
        row["bronze_ingested_at"] = ingestion[winners[row["station_id"], row["poll_id"]]]
    actual = []
    fields = set(expected[0]) if expected else set()
    for row in silver:
        assert fields.issubset(row), "Silver business/lineage columns missing"
        item = {k: row[k] for k in fields}
        for k in ("collected_at", "last_updated", "last_reported", "bronze_ingested_at"):
            if k in item:
                item[k] = instant(item[k])
        actual.append(item)
    if len(silver) != len(expected) or Counter(map(canonical, actual)) != Counter(map(canonical, expected)):
        raise AssertionError("Silver business content/lineage mismatch (missing, duplicate or changed)")
    rejected = sum(not e["valid"] for e in events)
    return {"produced": len(events), "accepted_occurrences": len(events) - rejected,
            "rejected": rejected, "duplicate_occurrences": len(events) - rejected - len(expected),
            "bronze_rows": len(bronze), "silver_rows": len(silver),
            "bronze_sha256": digest(actual_bronze), "silver_sha256": digest(actual), "status": "PASS"}
