"""Fixture source for tests/integration/bat_silver_e2e.sh (standard library only).

  python3 tests/integration/bat_silver_fixture.py build <dir> v1|v2

Archives for 2026-03 and 2026-11 with the CSV content of tests/batch/silver_fixtures.py
(the same records the Spark unit tests use) and an S3-style listing.xml.
v2 republishes 2026-11 with one trip changed (new staging generation).
Run from the repository root (imports tests.batch.silver_fixtures).
"""
import hashlib
import io
import sys
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tests.batch.silver_fixtures import MARCH, NOVEMBER, NOVEMBER_V2  # noqa: E402


def archive(members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in members:
            # Fixed timestamps: identical content gives identical archive bytes.
            info = zipfile.ZipInfo(name, date_time=(2026, 11, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(info, data)
    return buf.getvalue()


def build(target, version):
    target = Path(target)
    target.mkdir(parents=True, exist_ok=True)
    archives = {
        "202603-citibike-tripdata.zip": archive(MARCH),
        "202611-citibike-tripdata.zip": archive(NOVEMBER if version == "v1" else NOVEMBER_V2),
    }
    contents = []
    for name, data in sorted(archives.items()):
        (target / name).write_bytes(data)
        contents.append(f"<Contents><Key>{name}</Key><LastModified>2026-11-01T00:00:00.000Z</LastModified>"
                        f"<ETag>&quot;{hashlib.md5(data).hexdigest()}&quot;</ETag><Size>{len(data)}</Size></Contents>")
    (target / "listing.xml").write_text(
        '<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        "<Name>tripdata</Name><IsTruncated>false</IsTruncated>" + "".join(contents) + "</ListBucketResult>")
    print(f"fixture {version} in {target}: " + ", ".join(sorted(archives)))


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] != "build" or sys.argv[3] not in ("v1", "v2"):
        sys.exit(__doc__)
    build(sys.argv[2], sys.argv[3])
