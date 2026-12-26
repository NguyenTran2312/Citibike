"""Trip History files of 2013 to 2019: original columns -> the 13 contract fields.

Those years have 15 columns, with no ride_id or rideable_type. This module picks
the month's CSVs out of the yearly archive and rewrites them for staging. The
original CSVs stay unchanged in the month's raw ZIP.

ride_id is generated: "legacy-" plus 32 hex digits of a SHA-256 over all 15
original values (after the clean-up below). It depends only on the trip, so
reruns and re-split files give the same ID, it cannot equal a Citi Bike ID, and
an exact repeat of a record gets the same ID and is removed by Silver's dedup.

Must stay importable by Python 3.8, like manifest.py.
"""
from __future__ import annotations

import csv
import hashlib
import re
import shutil
import zipfile
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import List

from ingestion.trip_history.manifest import TRIP_COLUMNS, ArchiveValidationError, intended_csv_members

RIDE_ID_PREFIX = "legacy-"

# The 15 original columns, lower case and without spaces: the spelling varies
# ("starttime", "Start Time"), the order does not.
LEGACY_COLUMNS = [
    "tripduration",
    "starttime",
    "stoptime",
    "startstationid",
    "startstationname",
    "startstationlatitude",
    "startstationlongitude",
    "endstationid",
    "endstationname",
    "endstationlatitude",
    "endstationlongitude",
    "bikeid",
    "usertype",
    "birthyear",
    "gender",
]
MEMBER_CASUAL = {"Subscriber": "member", "Customer": "casual"}
NULL_MARKERS = frozenset({"", "\\N", "NULL"})

_US_TIME = re.compile(r"(\d{1,2})/(\d{1,2})/(\d{4}) (\d{1,2}):(\d{2})(?::(\d{2}))?")
_FLOAT_INTEGER = re.compile(r"(\d+)\.0")
_WHOLE_NUMBER_FIELDS = (0, 3, 7, 11, 13, 14)  # duration, station IDs, bike, birth year, gender


def is_legacy_header(header: List[str]) -> bool:
    return [name.replace(" ", "").lower() for name in header] == LEGACY_COLUMNS


def iso_time(value: str) -> str:
    """'9/1/2014 0:05' -> '2014-09-01 00:05:00'; any other text is returned unchanged."""
    match = _US_TIME.fullmatch(value)
    if match is None:
        return value
    try:
        return datetime(*(int(match.group(i) or 0) for i in (3, 1, 2, 4, 5, 6))).strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:  # not a real date or time: Silver marks it UNPARSABLE
        return value


def convert_record(row: List[str]) -> List[str]:
    """One original record as the 13 contract fields, in TRIP_COLUMNS order."""
    values = ["" if value in NULL_MARKERS else value for value in row]
    for i in _WHOLE_NUMBER_FIELDS:  # some files write 3162 as 3162.0
        match = _FLOAT_INTEGER.fullmatch(values[i])
        if match is not None:
            values[i] = match.group(1)
    values[1], values[2] = iso_time(values[1]), iso_time(values[2])
    digest = hashlib.sha256("\x1f".join(values).encode("utf-8")).hexdigest()
    return [
        RIDE_ID_PREFIX + digest[:32],
        "",  # rideable_type: not in the source
        values[1],
        values[2],
        values[4],
        values[3],
        values[8],
        values[7],
        values[5],
        values[6],
        values[9],
        values[10],
        MEMBER_CASUAL.get(values[12], values[12]),
    ]


def month_members(infos: List[zipfile.ZipInfo], ym: str) -> List[zipfile.ZipInfo]:
    """The CSVs that hold the month exactly once, from the trip CSVs of a yearly archive.

    2013 and 2018 hold each month both as one whole file, <YYYYMM>-citibike-tripdata.csv,
    and as numbered parts with the same trips. The whole file is used if there is one,
    otherwise all parts.
    """
    compact = ym.replace("-", "")
    whole_name = f"{compact}-citibike-tripdata.csv"
    named = [(PurePosixPath(info.filename.replace("\\", "/")).name, info) for info in infos]
    whole = [info for name, info in named if name == whole_name]
    return whole or sorted((info for name, info in named if name.startswith(compact)), key=lambda i: i.filename)


def build_month_archive(yearly_zip: Path, ym: str, target: Path) -> None:
    """Write the month's original CSVs, bytes unchanged, from a 2013 to 2019 yearly archive to a ZIP.

    The same yearly archive always gives the same ZIP bytes (names and dates are copied).
    """
    try:
        with zipfile.ZipFile(yearly_zip, "r") as source:
            members = month_members(intended_csv_members(source.infolist()), ym)
            if not members:
                raise ArchiveValidationError(f"{yearly_zip.name}: no trip CSV for {ym}")
            with zipfile.ZipFile(target, "w") as month_zip:
                for info in members:
                    copy = zipfile.ZipInfo(info.filename, info.date_time)
                    copy.compress_type = zipfile.ZIP_DEFLATED
                    copy.file_size = info.file_size
                    with source.open(info) as src, month_zip.open(copy, "w") as dst:
                        shutil.copyfileobj(src, dst, 1024 * 1024)  # BadZipFile on CRC mismatch
    except (zipfile.BadZipFile, zipfile.LargeZipFile, EOFError, NotImplementedError) as exc:
        raise ArchiveValidationError(f"{yearly_zip.name}: invalid ZIP ({exc})") from exc


def convert_csv(path: Path, member: str) -> List[str]:
    """Rewrite one original CSV in place with the 13 contract fields. Returns its original header.

    One output record per input record, in the same order; blank lines are dropped.
    """
    converted = path.with_name(path.name + ".converted")
    records = 0
    try:
        with path.open("r", encoding="utf-8", newline="") as src, \
                converted.open("w", encoding="utf-8", newline="") as dst:
            reader = csv.reader(src, delimiter=",", quotechar='"', doublequote=True, strict=True)
            header = next(reader, None)
            if header is None or not is_legacy_header(header):
                raise ArchiveValidationError(f"{member}: header {header!r} is not the 15 columns of 2013 to 2019")
            writer = csv.writer(dst, lineterminator="\n")
            writer.writerow(TRIP_COLUMNS)
            for row in reader:
                if not row:
                    continue
                records += 1
                if len(row) != len(LEGACY_COLUMNS):
                    raise ArchiveValidationError(
                        f"{member}: record {records} (line {reader.line_num}) has "
                        f"{len(row)} fields, expected {len(LEGACY_COLUMNS)}")
                writer.writerow(convert_record(row))
    except UnicodeDecodeError as exc:
        raise ArchiveValidationError(f"{member}: not valid UTF-8 ({exc})") from exc
    except csv.Error as exc:
        raise ArchiveValidationError(f"{member}: malformed CSV ({exc})") from exc
    converted.replace(path)
    return header
