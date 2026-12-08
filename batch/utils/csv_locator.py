"""Locate source records of a staged Trip History CSV (BAT-09, option A).

Counts records exactly as ingestion/trip_history/manifest.py validate_csv does
(csv.reader with the manifest dialect, blank lines skipped), so record numbers
agree with the manifest row_count. Pure Python: no Spark.
"""
from __future__ import annotations

import csv
import io
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, NamedTuple, Optional, Tuple

from ingestion.trip_history.manifest import TRIP_COLUMNS

RIDE_ID_INDEX = TRIP_COLUMNS.index("ride_id")

# A record as Bronze stores it: empty fields are NULL.
Values = Tuple[Optional[str], ...]


class Location(NamedTuple):
    record_number: int  # 1-based logical record after the header, blank lines skipped
    line_number: int    # physical line where the record ends (debugging only)


def iter_records(lines: Iterable[str], name: str = "csv") -> Iterator[Tuple[int, int, List[str]]]:
    """Yield (record_number, line_number, row) for each non-blank record after the header."""
    reader = csv.reader(lines, delimiter=",", quotechar='"', doublequote=True, strict=True)
    header = next(reader, None)
    if header != TRIP_COLUMNS:
        raise ValueError(f"{name}: header {header!r} does not match the 13 source fields")
    record = 0
    for row in reader:
        if not row:
            continue
        if len(row) != len(TRIP_COLUMNS):
            raise ValueError(
                f"{name}: record {record + 1} (line {reader.line_num}) has "
                f"{len(row)} fields, expected {len(TRIP_COLUMNS)}"
            )
        record += 1
        yield record, reader.line_num, row


def locate_records(path: Path, ride_ids: Iterable[str]) -> Dict[str, List[Location]]:
    """Map each wanted ride_id found in the file to its record locations, in file order."""
    wanted = set(ride_ids)
    found: Dict[str, List[Location]] = {}
    with path.open("r", encoding="utf-8", newline="") as f:
        for record, line, row in iter_records(f, path.name):
            if row[RIDE_ID_INDEX] in wanted:
                found.setdefault(row[RIDE_ID_INDEX], []).append(Location(record, line))
    return found


def normalize(row: List[str]) -> Values:
    """Values in Bronze form: an empty field is NULL."""
    return tuple(value if value != "" else None for value in row)


def records_by_id(text: str, ride_ids: Iterable[str], name: str = "csv") -> Dict[str, List[Tuple[int, Values]]]:
    """ride_id -> [(record_number, values)] for a staged CSV given as text."""
    wanted = set(ride_ids)
    found: Dict[str, List[Tuple[int, Values]]] = {}
    for record, _line, row in iter_records(io.StringIO(text, newline=""), name):
        if row[RIDE_ID_INDEX] in wanted:
            found.setdefault(row[RIDE_ID_INDEX], []).append((record, normalize(row)))
    return found


def located_records(text: str, ride_ids: Iterable[str], source_file: str) -> List[Tuple[str, str, int, Values]]:
    """(source_file, ride_id, record_number, values) for each wanted record in one staged CSV text.

    Runs on executors (called from flatMap), so the whole file never reaches the driver.
    """
    return [
        (source_file, ride_id, record, values)
        for ride_id, records in records_by_id(text, ride_ids, source_file).items()
        for record, values in records
    ]
