"""Fixture source for tests/integration/bat_bronze_e2e.sh (standard library only).

  python3 bat_fixture.py build <dir> v1|v2   archives + listing.xml + expected-<YYYY-MM>.json
  python3 bat_fixture.py compare <expected.json> <trino-json-lines>

v1: 2026-01 (two CSVs, one nested, plus __MACOSX metadata) and 2026-02.
v2: 2026-01 republished upstream: one member changed, one renamed, one removed.
Both listings also contain a Jersey City archive for 2026-03, which must never be used.
"""
import csv
import hashlib
import io
import json
import sys
import zipfile
from pathlib import Path

COLS = ["ride_id", "rideable_type", "started_at", "ended_at", "start_station_name",
        "start_station_id", "end_station_name", "end_station_id", "start_lat",
        "start_lng", "end_lat", "end_lng", "member_casual"]


def trip(ride, **kw):
    row = dict(zip(COLS, [ride, "classic_bike", "2026-01-05 08:00:00.123", "2026-01-05 08:20:00.456",
                          "W 21 St & 6 Ave", "6140.05", "Broadway & E 14 St", "05905.01",
                          "40.741", "-73.994", "40.734", "-73.990", "member"]))
    row.update(kw)
    return row


V1 = {
    "2026-01": [
        ("nested/202601-citibike-tripdata_1.csv", [
            trip("A1"),
            trip("A2", start_station_name="Main, Street", start_station_id=""),  # quoted comma, NULL id
            trip("A3", end_station_name='Say "Hi"\nPlaza', end_station_id="",  # multiline record
                 started_at="2026-03-08 02:30:00", ended_at="2026-11-01 01:30:00.5"),
        ]),
        ("202601-citibike-tripdata_2.csv", [trip("B1", rideable_type="electric_bike"),
                                            trip("B2", member_casual="casual")]),
        ("__MACOSX/nested/._202601-citibike-tripdata_1.csv", None),
    ],
    "2026-02": [
        ("202602-citibike-tripdata_1.csv", [trip("F1", started_at="2026-02-01 00:00:00"),
                                            trip("F2", end_station_id="00007")]),
    ],
}
V2 = dict(V1)
V2["2026-01"] = [
    ("202601-citibike-tripdata_1.csv", [trip("A1"), trip("A2", start_station_name="Changed, Name")]),
    ("202601-citibike-tripdata_3.csv", [trip("C1")]),
]


def csv_bytes(rows):
    out = io.StringIO(newline="")
    w = csv.writer(out, lineterminator="\n")
    w.writerow(COLS)
    for r in rows:
        w.writerow([r[c] for c in COLS])
    return out.getvalue().encode("utf-8")


def build(target, version):
    target = Path(target)
    target.mkdir(parents=True, exist_ok=True)
    months = V1 if version == "v1" else V2
    archives = {}
    for ym, members in months.items():
        name = ym.replace("-", "") + "-citibike-tripdata.zip"
        buf = io.BytesIO()
        expected = []
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for member, rows in members:
                # Fixed timestamps: identical content gives identical archive bytes.
                info = zipfile.ZipInfo(member, date_time=(2026, 11, 1, 0, 0, 0))
                info.compress_type = zipfile.ZIP_DEFLATED
                if rows is None:
                    z.writestr(info, b"\x00\x05\x16\x07AppleDouble")
                    continue
                z.writestr(info, csv_bytes(rows))
                for r in rows:
                    e = {c: (r[c] if r[c] != "" else None) for c in COLS}
                    e["source_file"] = member.rsplit("/", 1)[-1]
                    expected.append(e)
        archives[name] = buf.getvalue()
        (target / f"expected-{ym}.json").write_text(json.dumps(sorted(expected, key=lambda e: e["ride_id"]), indent=1))
    archives["JC-202603-citibike-tripdata.zip"] = archives["202602-citibike-tripdata.zip"]
    contents = []
    for name, data in sorted(archives.items()):
        (target / name).write_bytes(data)
        contents.append(f"<Contents><Key>{name}</Key><LastModified>2026-11-01T00:00:00.000Z</LastModified>"
                        f"<ETag>&quot;{hashlib.md5(data).hexdigest()}&quot;</ETag><Size>{len(data)}</Size></Contents>")
    (target / "listing.xml").write_text(
        '<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        "<Name>tripdata</Name><IsTruncated>false</IsTruncated>" + "".join(contents) + "</ListBucketResult>")
    print(f"fixture {version} in {target}: " + ", ".join(sorted(archives)))


def compare(expected_path, actual_path):
    expected = json.loads(Path(expected_path).read_text())
    actual = sorted((json.loads(line) for line in Path(actual_path).read_text().splitlines() if line.strip()),
                    key=lambda r: r["ride_id"])
    actual = [{k: r.get(k) for k in COLS + ["source_file"]} for r in actual]
    if actual != expected:
        print(f"MISMATCH {expected_path}\n expected={json.dumps(expected)}\n actual  ={json.dumps(actual)}")
        return 1
    print(f"match {expected_path}: {len(actual)} rows, all 13 fields + source_file")
    return 0


if __name__ == "__main__":
    if sys.argv[1] == "build":
        build(sys.argv[2], sys.argv[3])
    elif sys.argv[1] == "compare":
        sys.exit(compare(sys.argv[2], sys.argv[3]))
    else:
        sys.exit(__doc__)
