"""Rows of lakehouse.silver.trips_conflict_audit (contracts 1.1, nine columns; BAT-09).

Pure Python, applied on the driver to the collected conflicting records (they
are rare). Values are compared exactly as Bronze stores them: None (NULL) is a
value of its own and never equal to any string, so no sentinel is needed (F5).
"""
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from ingestion.trip_history.manifest import TRIP_COLUMNS

AUDIT_COLUMNS = [
    "ride_id", "record_hash", "source_month", "source_file", "row_number",
    "detected_at", "conflict_fields", "resolution_status", "resolution_reason",
]
RESOLUTION_STATUS = "EXCLUDED_FROM_SILVER"
RESOLUTION_REASON = "conflicting content for the same ride_id; kept for audit, not merged"

Values = Tuple[Optional[str], ...]  # the 13 source columns, in TRIP_COLUMNS order


def conflict_fields(records: Iterable[Sequence[Optional[str]]]) -> str:
    """Comma-joined names (source order) of the columns whose values are not all equal."""
    rows = list(records)
    return ",".join(
        name for i, name in enumerate(TRIP_COLUMNS) if len({row[i] for row in rows}) > 1
    )


def conflict_fields_by_ride(records: Iterable[Tuple[str, Values]]) -> Dict[str, str]:
    """(ride_id, values) for every conflicting record -> ride_id -> conflict_fields."""
    grouped: Dict[str, List[Values]] = {}
    for ride_id, values in records:
        grouped.setdefault(ride_id, []).append(values)
    return {ride_id: conflict_fields(rows) for ride_id, rows in grouped.items()}
