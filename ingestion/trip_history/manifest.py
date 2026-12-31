"""Trip History archive inspection and manifest (BAT-02, BAT-03).

The manifest at trip_history/nyc/year=YYYY/month=MM/manifest.json is the only
signal that a month is ready for Bronze. It is written last, after every
staged CSV of the month has been uploaded, and lists exactly those objects.

Must stay importable by Python 3.8 (the Spark image runs the Batch tests that
build fixtures with this module).
"""
from __future__ import annotations

import csv
import hashlib
import json
import re
import zipfile
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Callable, List, Optional, Tuple

MANIFEST_VERSION = 2
STATUS_READY = "ready"
STATUS_STAGING = "staging"  # objects of this manifest's generation are being (re)written

# The 13 source fields, in source order (docs/contracts.md 1.1). Every CSV
# member must have exactly this header; batch/jobs/trips_bronze.py has the same list.
TRIP_COLUMNS = [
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

# Supported input: RFC 4180 CSV, UTF-8 without BOM, comma separated, '"' quoted,
# quotes escaped by doubling; quoted fields may contain commas and newlines.
# Bronze reads with the same settings (multiLine, quote='"', escape='"').
CSV_DIALECT = {
    "encoding": "utf-8",
    "delimiter": ",",
    "quote": '"',
    "escape": '"',
    "multiline_fields": True,
    "header": True,
}

# Staged object names are also Bronze's source_file values.
SAFE_FILE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*\.csv$")


class ArchiveValidationError(ValueError):
    """The archive cannot be staged as is. Deterministic: retrying does not help."""


@dataclass
class CsvMemberInfo:
    member_name: str  # full path inside the ZIP
    headers: List[str]
    row_count: int  # logical CSV records after the header (not physical lines)
    source_file: str = ""  # staged object name; Bronze source_file
    staged_key: str = ""
    size_bytes: int = 0
    sha256: str = ""
    zip_crc32: int = 0
    multiline_records: int = 0  # records with a newline inside a quoted field
    object_etag: str = ""  # ETag of the staged object, recorded after upload
    source_headers: Optional[List[str]] = None  # original header, if the CSV was converted for staging


@dataclass
class TripManifest:
    month: str
    source_url: str
    archive_name: str
    size_bytes: int
    sha256: str
    zip_members: List[str]
    csv_members: List[CsvMemberInfo] = field(default_factory=list)
    status: str = STATUS_STAGING
    downloaded_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    error_message: Optional[str] = None
    manifest_version: int = MANIFEST_VERSION
    raw_key: str = ""
    raw_object_etag: str = ""
    generation: str = ""
    staging_prefix: str = ""
    total_records: int = 0
    source_etag: str = ""
    source_size: Optional[int] = None
    source_last_modified: str = ""
    csv_dialect: dict = field(default_factory=lambda: dict(CSV_DIALECT))

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, ensure_ascii=False)

    @classmethod
    def from_json(cls, raw_text: str) -> "TripManifest":
        data = json.loads(raw_text)
        known = set(CsvMemberInfo.__dataclass_fields__)
        csv_members = [
            CsvMemberInfo(**{k: v for k, v in item.items() if k in known})
            for item in data.get("csv_members", [])
        ]
        fields = set(cls.__dataclass_fields__) - {"csv_members"}
        kwargs = {k: v for k, v in data.items() if k in fields}
        kwargs.setdefault("manifest_version", 1)  # PR #41 manifests had no version
        kwargs.setdefault("status", "unknown")
        return cls(csv_members=csv_members, **kwargs)

    def withdrawn(self, reason: str) -> "TripManifest":
        """A copy with status 'staging': Bronze refuses it and the downloader rebuilds the month."""
        return replace(self, status=STATUS_STAGING, error_message=reason)

    def stored_objects(self) -> List[Tuple[str, int, str, str]]:
        """(key, size, sha256, etag) of the raw archive and every staged CSV."""
        objects = [(self.raw_key, self.size_bytes, self.sha256, self.raw_object_etag)]
        objects.extend(
            (m.staged_key, m.size_bytes, m.sha256, m.object_etag) for m in self.csv_members
        )
        return objects


def compute_sha256(file_path: Path) -> str:
    h = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def is_metadata_member(name: str) -> bool:
    """macOS resource forks (__MACOSX/, ._*) and other hidden files: never trip data."""
    parts = PurePosixPath(name.replace("\\", "/")).parts
    return any(part == "__MACOSX" for part in parts) or (bool(parts) and parts[-1].startswith("."))


def intended_csv_members(infos: List[zipfile.ZipInfo]) -> List[zipfile.ZipInfo]:
    return [
        info for info in infos
        if not info.is_dir()
        and not is_metadata_member(info.filename)
        and info.filename.lower().endswith(".csv")
    ]


def extract_month_archive(yearly_zip: Path, archive_name: str, target: Path) -> None:
    """Copy the month's ZIP out of a yearly archive (one ZIP per month at any depth) to target.

    Raises ArchiveValidationError unless exactly one member has that file name
    and it passes its CRC check. The month's ZIP itself is not inspected here.
    """
    try:
        with zipfile.ZipFile(yearly_zip, "r") as zf:
            found = [
                info for info in zf.infolist()
                if not info.is_dir()
                and not is_metadata_member(info.filename)
                and PurePosixPath(info.filename.replace("\\", "/")).name == archive_name
            ]
            if len(found) != 1:
                raise ArchiveValidationError(
                    f"{yearly_zip.name}: {len(found)} members named {archive_name}, expected 1")
            with zf.open(found[0]) as src, target.open("wb") as dst:
                for chunk in iter(lambda: src.read(1024 * 1024), b""):  # BadZipFile on CRC mismatch
                    dst.write(chunk)
    except (zipfile.BadZipFile, zipfile.LargeZipFile, EOFError, NotImplementedError) as exc:
        raise ArchiveValidationError(f"{yearly_zip.name}: invalid ZIP ({exc})") from exc


def validate_csv(path: Path, member: str) -> Tuple[List[str], int, int]:
    """Parse one CSV with the supported dialect. Returns (header, records, multiline records)."""
    records = 0
    multiline = 0
    try:
        with path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.reader(f, delimiter=",", quotechar='"', doublequote=True, strict=True)
            header = next(reader, None)
            if header is None:
                raise ArchiveValidationError(f"{member}: empty file, no header")
            if header != TRIP_COLUMNS:
                raise ArchiveValidationError(
                    f"{member}: header {header!r} does not match the 13 source fields "
                    f"{TRIP_COLUMNS!r} (names and order must match exactly)"
                )
            for row in reader:
                if not row:  # blank line; Spark skips them too
                    continue
                if len(row) != len(TRIP_COLUMNS):
                    raise ArchiveValidationError(
                        f"{member}: record {records + 1} (line {reader.line_num}) has "
                        f"{len(row)} fields, expected {len(TRIP_COLUMNS)}"
                    )
                records += 1
                if any("\n" in value or "\r" in value for value in row):
                    multiline += 1
    except UnicodeDecodeError as exc:
        raise ArchiveValidationError(f"{member}: not valid UTF-8 ({exc})") from exc
    except csv.Error as exc:
        raise ArchiveValidationError(f"{member}: malformed CSV ({exc})") from exc
    return header, records, multiline


def inspect_and_extract_zip(
    zip_path: Path,
    extract_dir: Path,
    source_url: str,
    month: str,
    raw_key: str = "",
    staging_prefix: str = "",
    convert: Optional[Callable[[Path, str], List[str]]] = None,
) -> Tuple[TripManifest, List[Path]]:
    """Verify the archive and extract its trip CSVs into extract_dir.

    Raises ArchiveValidationError unless: the ZIP is readable and every member
    passes its CRC check; there is at least one trip CSV (metadata members
    excluded); CSV file names are unique and safe; every CSV has the exact
    13-field header and well-formed records; the month has at least one record.
    Files are written only as extract_dir/<file name>, never at a path taken
    from the archive. The returned manifest has status 'staging'; the caller
    publishes it as 'ready' after uploading every staged object.

    convert (2013 to 2019 only) rewrites each extracted CSV with the 13 fields
    before it is validated and returns the original header; the manifest then
    describes the converted file, except member_name and zip_crc32.
    """
    extract_dir.mkdir(parents=True, exist_ok=True)
    sha256 = compute_sha256(zip_path)
    size_bytes = zip_path.stat().st_size
    generation = sha256[:16]
    prefix = f"{staging_prefix}/{generation}" if staging_prefix else generation

    extracted: List[Path] = []
    csv_members: List[CsvMemberInfo] = []
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            infos = zf.infolist()
            members = [i.filename for i in infos if not i.is_dir()]
            wanted = intended_csv_members(infos)
            if not wanted:
                raise ArchiveValidationError(f"{zip_path.name}: no trip CSV members in {members!r}")
            seen = {}
            for info in wanted:
                base = PurePosixPath(info.filename.replace("\\", "/")).name
                if not SAFE_FILE_NAME.match(base):
                    raise ArchiveValidationError(f"{info.filename}: unsupported CSV file name")
                if base.lower() in seen:
                    raise ArchiveValidationError(
                        f"{zip_path.name}: members {seen[base.lower()]!r} and {info.filename!r} "
                        f"have the same file name; staging would lose one"
                    )
                seen[base.lower()] = info.filename

            wanted_ids = {id(i) for i in wanted}
            for info in infos:
                if info.is_dir():
                    continue
                if id(info) not in wanted_ids:
                    # Not staged, but still CRC-checked: the archive must be intact.
                    with zf.open(info) as src:
                        while src.read(1024 * 1024):
                            pass
                    continue
                base = PurePosixPath(info.filename.replace("\\", "/")).name
                target = extract_dir / base
                h = hashlib.sha256()
                size = 0
                with zf.open(info) as src, target.open("wb") as dst:
                    while True:
                        buf = src.read(1024 * 1024)  # BadZipFile on CRC mismatch at EOF
                        if not buf:
                            break
                        h.update(buf)
                        size += len(buf)
                        dst.write(buf)
                source_headers = None
                if convert is not None:
                    source_headers = convert(target, info.filename)
                    size = target.stat().st_size
                digest = h.hexdigest() if convert is None else compute_sha256(target)
                headers, records, multiline = validate_csv(target, info.filename)
                extracted.append(target)
                csv_members.append(
                    CsvMemberInfo(
                        member_name=info.filename,
                        headers=headers,
                        row_count=records,
                        source_file=base,
                        staged_key=f"{prefix}/{base}",
                        size_bytes=size,
                        sha256=digest,
                        zip_crc32=info.CRC,
                        multiline_records=multiline,
                        source_headers=source_headers,
                    )
                )
    except (zipfile.BadZipFile, zipfile.LargeZipFile, EOFError, NotImplementedError) as exc:
        raise ArchiveValidationError(f"{zip_path.name}: invalid ZIP ({exc})") from exc

    total = sum(m.row_count for m in csv_members)
    if total == 0:
        raise ArchiveValidationError(f"{zip_path.name}: CSV members contain no trip records")

    manifest = TripManifest(
        month=month,
        source_url=source_url,
        archive_name=zip_path.name,
        size_bytes=size_bytes,
        sha256=sha256,
        zip_members=members,
        csv_members=csv_members,
        status=STATUS_STAGING,
        raw_key=raw_key,
        generation=generation,
        staging_prefix=prefix,
        total_records=total,
    )
    return manifest, extracted
