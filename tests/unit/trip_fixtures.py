"""Shared fixtures for the Trip History unit tests: CSV/ZIP builders and an in-memory S3."""
import csv
import hashlib
import io
import zipfile

from botocore.exceptions import ClientError

from ingestion.trip_history.manifest import TRIP_COLUMNS


def trip_row(ride="A", **overrides):
    row = {
        "ride_id": ride,
        "rideable_type": "classic_bike",
        "started_at": "2026-01-01 01:02:03.004",
        "ended_at": "2026-01-01 01:12:03.004",
        "start_station_name": "Main, Street",
        "start_station_id": "",
        "end_station_name": "End",
        "end_station_id": "0001.01",
        "start_lat": "40.1",
        "start_lng": "-73.1",
        "end_lat": "40.2",
        "end_lng": "-73.2",
        "member_casual": "member",
    }
    row.update(overrides)
    return row


def csv_bytes(rows, columns=None):
    columns = columns or TRIP_COLUMNS
    out = io.StringIO(newline="")
    w = csv.writer(out, lineterminator="\r\n")
    w.writerow(columns)
    for r in rows:
        w.writerow([r.get(c, "") for c in columns])
    return out.getvalue().encode("utf-8")


def zip_bytes(members):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for name, data in members:
            z.writestr(name, data)
    return out.getvalue()


def corrupt_member_crc(data, member_bytes):
    """Flip one byte of a stored (uncompressed) member so its CRC check fails."""
    i = data.index(member_bytes)
    return data[:i] + bytes([data[i] ^ 0x01]) + data[i + 1:]


class FakeS3:
    """Enough of the boto3 S3 client for the downloader. ETag = MD5, as MinIO single-part."""

    def __init__(self):
        self.objects = {}  # (bucket, key) -> [bytes, etag]
        self.puts = []  # (key, bytes) for every write, in order
        self.fail_upload = None  # callable(key) -> bool

    @staticmethod
    def _missing(op):
        return ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, op)

    def _store(self, bucket, key, data):
        self.objects[(bucket, key)] = [data, hashlib.md5(data).hexdigest()]
        self.puts.append((key, data))

    def head_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise self._missing("HeadObject")
        data, etag = self.objects[(Bucket, Key)]
        return {"ContentLength": len(data), "ETag": '"%s"' % etag}

    def get_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise self._missing("GetObject")
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)][0])}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        self._store(Bucket, Key, Body)

    def upload_file(self, Filename, Bucket, Key):
        if self.fail_upload and self.fail_upload(Key):
            raise ConnectionError("injected upload failure for " + Key)
        with open(Filename, "rb") as f:
            self._store(Bucket, Key, f.read())

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        keys = sorted(k for b, k in self.objects if b == Bucket and k.startswith(Prefix))
        return {"Contents": [{"Key": k} for k in keys], "IsTruncated": False}

    def delete_objects(self, Bucket, Delete):
        for o in Delete["Objects"]:
            self.objects.pop((Bucket, o["Key"]), None)

    # test helpers
    def keys(self, prefix=""):
        return sorted(k for _, k in self.objects if k.startswith(prefix))

    def data(self, key, bucket="raw"):
        return self.objects[(bucket, key)][0]

    def rot_in_place(self, key, data, bucket="raw"):
        """Change bytes without a new ETag (disk corruption, not an S3 write)."""
        self.objects[(bucket, key)][0] = data
