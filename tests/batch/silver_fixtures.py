"""Silver trips fixture: staged CSV content shared by tests/batch/test_trips_silver.py
and tests/integration/bat_silver_fixture.py. Standard library only.

Covers: clean records, identical duplicates (across files), conflicting records
(NULL vs the literal "NULL", across months, inside multiline records), quoted CRLF
and LF inside fields, CRLF and LF files, a blank line, escaped quotes, quoted
empty values, the 2026 DST gap and overlap, end before start, an unparsable time,
a missing ride_id.
"""
from ingestion.trip_history.manifest import TRIP_COLUMNS


def q(value):
    """A quoted CSV field, quotes doubled."""
    return '"' + value.replace('"', '""') + '"'


def rec(ride, **fields):
    """One CSV record as raw text; values are written as given (quote them with q())."""
    row = {
        "ride_id": ride, "rideable_type": "classic_bike",
        "started_at": "2026-03-10 08:00:00", "ended_at": "2026-03-10 08:20:00",
        "start_station_name": "S", "start_station_id": "100",
        "end_station_name": "E", "end_station_id": "200",
        "start_lat": "40.1", "start_lng": "-73.1", "end_lat": "40.2", "end_lng": "-73.2",
        "member_casual": "member",
    }
    row.update(fields)
    return ",".join(row[c] for c in TRIP_COLUMNS)


def csv_file(lines, eol):
    """Header + lines joined by eol; an empty string in lines is a blank line."""
    return (",".join(TRIP_COLUMNS) + eol + eol.join(lines) + eol).encode("utf-8")


# March: CRLF file with a quoted CRLF inside a field, a blank line, escaped quotes,
# quoted empty value, the DST gap; LF file with a quoted LF. Logical record numbers
# are in the comments (physical lines differ: X1 spans two lines, one line is blank).
MAR_A = csv_file([
    rec("C1", started_at="2026-03-08 01:30:00", ended_at="2026-03-08 03:10:00"),  # 1
    rec("D1"),                                                                     # 2
    rec("X1", start_station_name=q("Line\r\nBreak"), end_station_id=""),          # 3
    "",
    rec("G1", started_at="2026-03-08 02:30:00", ended_at="2026-03-08 03:30:00"),  # 4
    rec("X1", start_station_name=q("Line\r\nBreak"), end_station_id="NULL"),      # 5
    rec("Q1", start_station_name=q('Say "Hi", St'), start_station_id=q("")),      # 6
    rec("X1", start_station_name=q("Line\r\nBreak"), end_station_id=""),          # 7
], "\r\n")
MAR_B = csv_file([
    rec("D1"),                                                                     # 1
    rec("X2"),                                                                     # 2
    rec("E1", start_station_name=q("multi\nline"),
        started_at="2026-03-31 23:59:59.999", ended_at="2026-04-01 00:10:00"),     # 3
], "\n")
# November: the DST overlap, end before start, unparsable time, missing ride_id.
NOV_LINES = [
    rec("A1", started_at="2026-11-01 01:30:00", ended_at="2026-11-01 02:10:00"),  # 1
    rec("X2", rideable_type="electric_bike", member_casual="casual"),              # 2
    rec("B1", started_at="2026-11-05 10:30:00", ended_at="2026-11-05 10:00:00"),  # 3
    rec("U1", started_at="not-a-time"),                                            # 4
    rec(""),                                                                       # 5
    rec("X3", end_station_name=q("multi\nline"), end_lat="40.2"),                  # 6
    rec("X3", end_station_name=q("multi\nline"), end_lat="40.3"),                  # 7
]
NOV_A = csv_file(NOV_LINES, "\r\n")

MARCH = [("mar-a.csv", MAR_A), ("nested/mar-b.csv", MAR_B)]
NOVEMBER = [("nov-a.csv", NOV_A)]

FULL_AUDIT = sorted([
    ("X1", "2026-03", "mar-a.csv", 3, "end_station_id"),
    ("X1", "2026-03", "mar-a.csv", 5, "end_station_id"),
    ("X1", "2026-03", "mar-a.csv", 7, "end_station_id"),
    ("X2", "2026-03", "mar-b.csv", 2, "rideable_type,member_casual"),
    ("X2", "2026-11", "nov-a.csv", 2, "rideable_type,member_casual"),
    ("X3", "2026-11", "nov-a.csv", 6, "end_lat"),
    ("X3", "2026-11", "nov-a.csv", 7, "end_lat"),
])
FULL_SILVER_IDS = ["A1", "B1", "C1", "D1", "E1", "G1", "Q1", "U1"]

# Independent association of source variants with logical positions. Selectors
# identify the 13-column Bronze payload whose hash belongs at each CSV record.
# In particular, X1 rows 3/7 contain NULL, while row 5 contains literal "NULL".
FULL_AUDIT_SOURCES = [
    ("X1", "2026-03", "mar-a.csv", 3, {"end_station_id": None}),
    ("X1", "2026-03", "mar-a.csv", 5, {"end_station_id": "NULL"}),
    ("X1", "2026-03", "mar-a.csv", 7, {"end_station_id": None}),
    ("X2", "2026-03", "mar-b.csv", 2, {"rideable_type": "classic_bike", "member_casual": "member"}),
    ("X2", "2026-11", "nov-a.csv", 2, {"rideable_type": "electric_bike", "member_casual": "casual"}),
    ("X3", "2026-11", "nov-a.csv", 6, {"end_lat": "40.2"}),
    ("X3", "2026-11", "nov-a.csv", 7, {"end_lat": "40.3"}),
]

# The November archive republished upstream with one trip changed: a new staging generation.
NOVEMBER_V2 = [("nov-a.csv", csv_file(
    NOV_LINES[:2] + [rec("B1", started_at="2026-11-05 10:30:00", ended_at="2026-11-05 11:00:00")]
    + NOV_LINES[3:], "\r\n"))]
