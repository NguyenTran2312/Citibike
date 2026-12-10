"""Which staged source a Bronze month was loaded from, and whether it is still there (BAT-09, F1).

Pure Python. Bronze records, on the snapshot that replaced a month, the summary
properties citibike.source-month, citibike.archive-sha256 and
citibike.staging-generation (batch/jobs/trips_bronze.py replace_month). The
row_number of a conflicting record is only meaningful when it is counted in
the very staged CSV that Bronze read, so Silver:
  1. finds, in the ancestry of the Bronze snapshot it reads, the latest snapshot
     that replaced that month (not simply the table's latest snapshot: other
     months are loaded at other times);
  2. requires its generation and archive SHA-256 to equal the current ready
     manifest, and every staged key of the manifest to live under that generation.
Anything it cannot prove fails the run before publication.
"""
from typing import Dict, Mapping, NamedTuple, Optional

MONTH_KEY = "citibike.source-month"
ARCHIVE_KEY = "citibike.archive-sha256"
GENERATION_KEY = "citibike.staging-generation"

# Iceberg operations that rewrite files without changing table content (compaction).
CONTENT_PRESERVING = {"replace"}


class SourceIdentityError(ValueError):
    """The source of a Bronze month is stale or cannot be verified; rerun Bronze for the month."""


class Snapshot(NamedTuple):
    snapshot_id: int
    parent_id: Optional[int]
    operation: str
    summary: Mapping[str, str]


def month_snapshot(snapshots: Dict[int, Snapshot], head_id: int, ym: str) -> Snapshot:
    """The latest snapshot in head_id's ancestry that replaced month ym.

    Newer snapshots may be Bronze loads of other months (they never touch ym) or
    content-preserving rewrites. Any other newer snapshot could have changed ym,
    so the month's source cannot be proven.
    """
    current = snapshots.get(head_id)
    if current is None:
        raise SourceIdentityError(f"{ym}: Bronze snapshot {head_id} not found")
    while current is not None:
        month = current.summary.get(MONTH_KEY)
        if month == ym:
            return current
        if month is None and current.operation not in CONTENT_PRESERVING:
            raise SourceIdentityError(
                f"{ym}: Bronze snapshot {current.snapshot_id} ({current.operation}) was not written "
                f"by the Bronze job, so it may have changed the month; rerun Bronze for {ym}")
        current = snapshots.get(current.parent_id) if current.parent_id is not None else None
    raise SourceIdentityError(
        f"{ym}: no snapshot in the Bronze history records which source the month was loaded from "
        f"(loaded before these properties existed, or the snapshot was expired); rerun Bronze for {ym}")


def check_source_identity(ym: str, summary: Mapping[str, str], manifest: dict) -> str:
    """Raise unless the month's Bronze snapshot and the ready manifest name the same source.
    Returns the generation."""
    generation = summary.get(GENERATION_KEY) or ""
    archive = summary.get(ARCHIVE_KEY) or ""
    if not generation or not archive:
        raise SourceIdentityError(
            f"{ym}: the Bronze snapshot of the month has no staging generation or archive SHA-256; "
            f"rerun Bronze for {ym}")
    m_generation = str(manifest.get("generation") or "")
    m_archive = str(manifest.get("sha256") or "")
    if (m_generation, m_archive) != (generation, archive):
        raise SourceIdentityError(
            f"{ym}: Bronze was loaded from generation {generation} (archive {archive[:12]}...) but the "
            f"ready manifest is generation {m_generation or '?'} (archive {m_archive[:12] or '?'}...): "
            f"the month was re-staged after Bronze; rerun Bronze for {ym}, then Silver")
    prefix = f"trip_history/staging/{ym}/{generation}/"
    for member in manifest["csv_members"]:
        if not str(member.get("staged_key", "")).startswith(prefix):
            raise SourceIdentityError(
                f"{ym}: staged key {member.get('staged_key')!r} is not under {prefix}")
    return generation
