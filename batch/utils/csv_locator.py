"""Locate source records of a staged Trip History CSV (BAT-09, option A).

Counts records exactly as ingestion/trip_history/manifest.py validate_csv does
(csv.reader with the manifest dialect, blank lines skipped), so the record
numbers agree with the manifest row_count. Pure Python: no Spark, no I/O
beyond reading the one file.
"""
from __future__ import annotations

import csv
from pathlib import Path
from typing import Dict, Iterable, List, NamedTuple

from ingestion.trip_history.manifest import TRIP_COLUMNS

RIDE_ID_INDEX = TRIP_COLUMNS.index("ride_id")


class Location(NamedTuple):
    record_number: int  # 1-based logical record after the header, blank lines skipped
    line_number: int    # physical line where the record ends (debugging only)


def locate_records(path: Path, ride_ids: Iterable[str]) -> Dict[str, List[Location]]:
    """Map each wanted ride_id found in the file to its record locations, in file order."""
    wanted = set(ride_ids)
    found: Dict[str, List[Location]] = {}
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter=",", quotechar='"', doublequote=True, strict=True)
        header = next(reader, None)
        if header != TRIP_COLUMNS:
            raise ValueError(f"{path.name}: header {header!r} does not match the 13 source fields")
        record = 0
        for row in reader:
            if not row:
                continue
            if len(row) != len(TRIP_COLUMNS):
                raise ValueError(
                    f"{path.name}: record {record + 1} (line {reader.line_num}) has "
                    f"{len(row)} fields, expected {len(TRIP_COLUMNS)}"
                )
            record += 1
            key = row[RIDE_ID_INDEX]
            if key in wanted:
                found.setdefault(key, []).append(Location(record, reader.line_num))
    return found
