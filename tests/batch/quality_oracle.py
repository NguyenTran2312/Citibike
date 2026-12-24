"""Independent, bounded-fixture BAT-12 oracle. No production transform imports.

Call only with deterministic test data, never collect a production table here.
Expectations are derived from the 13 source values, not production record_hash.
"""
import hashlib
import json
from collections import Counter, defaultdict

from ingestion.trip_history.manifest import TRIP_COLUMNS


def source_hash(row):
    payload = {name: row[name] for name in TRIP_COLUMNS}
    return hashlib.sha256(json.dumps(
        payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


def reconcile(bronze, silver, audit, source_positions=None):
    grouped = defaultdict(list)
    rejected = 0
    for row in bronze:
        key = row["ride_id"]
        if key is None or not key.strip():
            rejected += 1
        else:
            grouped[key].append(row)
    clean, conflicts = {}, {}
    for key, rows in grouped.items():
        variants = {tuple(row[c] for c in TRIP_COLUMNS) for row in rows}
        (clean if len(variants) == 1 else conflicts)[key] = rows

    assert Counter(row["ride_id"] for row in silver) == Counter({key: 1 for key in clean}), \
        "Silver business keys/uniqueness do not match clean Bronze rides"
    for row in silver:
        source = min(clean[row["ride_id"]], key=lambda r: (r["source_month"], r["source_file"]))
        assert row["record_hash"] == source_hash(source), "Silver payload hash differs from source"
        for name in ("source_month", "source_file", "rideable_type", "start_station_id",
                     "end_station_id", "member_casual"):
            assert row[name] == source[name], "Silver changed " + name
        for name in ("ride_id", "record_hash", "source_month", "source_file"):
            assert row[name] is not None and row[name].strip(), "Missing identifier: " + name

    expected = Counter((key, source_hash(r), r["source_month"], r["source_file"])
                       for key, rows in conflicts.items() for r in rows)
    actual = Counter((r["ride_id"], r["record_hash"], r["source_month"], r["source_file"])
                     for r in audit)
    assert actual == expected, "Audit must preserve every conflicting source occurrence"
    if source_positions is not None:
        expected_positions = Counter()
        for key, month, source_file, number, selector in source_positions:
            hashes = {source_hash(r) for r in grouped[key]
                      if r["source_month"] == month and r["source_file"] == source_file
                      and all(r[name] == value for name, value in selector.items())}
            assert len(hashes) == 1, "Fixture source position has no unambiguous payload"
            expected_positions[(key, hashes.pop(), month, source_file, number)] += 1
        actual_positions = Counter((r["ride_id"], r["record_hash"], r["source_month"],
                                    r["source_file"], r["row_number"]) for r in audit)
        assert actual_positions == expected_positions, "Audit hash belongs to the wrong source record position"
    positions = set()
    for row in audit:
        key = row["ride_id"]
        differing = [c for c in TRIP_COLUMNS if len({r[c] for r in conflicts[key]}) > 1]
        assert row["conflict_fields"] == ",".join(differing), "Incorrect conflict_fields"
        assert row["resolution_status"] == "EXCLUDED_FROM_SILVER"
        assert row["resolution_reason"], "Missing audit resolution reason"
        assert row["detected_at"] is not None, "Missing audit timestamp"
        pos = (row["source_month"], row["source_file"], row["row_number"])
        assert isinstance(pos[2], int) and pos[2] > 0 and pos not in positions, \
            "Invalid or reused logical record position"
        positions.add(pos)
    duplicates = sum(len(rows) - 1 for rows in clean.values())
    report = dict(bronze_records=len(bronze), silver_rows=len(silver),
                  clean_duplicate_records=duplicates, conflict_records=len(audit),
                  conflict_ride_ids=len(conflicts), rejected_without_ride_id=rejected)
    assert len(bronze) == len(silver) + duplicates + len(audit) + rejected, \
        "Source records were silently lost or counted twice"
    return report
