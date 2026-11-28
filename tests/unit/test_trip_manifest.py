"""BAT-02 / BAT-03: checksum, ZIP verification and extraction, CSV header and record validation.

Run: PYTHONPATH=. python -m unittest tests.unit.test_trip_manifest -v
"""
import csv
import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from trip_fixtures import corrupt_member_crc, csv_bytes, trip_row, zip_bytes  # noqa: E402

from ingestion.trip_history import manifest as m  # noqa: E402

STAGING = "trip_history/staging/2026-01"
RAW_KEY = "trip_history/nyc/year=2026/month=01/202601-citibike-tripdata.zip"


class ManifestTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def inspect(self, members=None, data=None):
        zpath = self.root / "work" / "202601-citibike-tripdata.zip"
        zpath.parent.mkdir(parents=True, exist_ok=True)
        zpath.write_bytes(data if data is not None else zip_bytes(members))
        return m.inspect_and_extract_zip(zpath, self.root / "work" / "extracted",
                                         "http://src/202601-citibike-tripdata.zip", "2026-01",
                                         raw_key=RAW_KEY, staging_prefix=STAGING)

    def rejects(self, pattern, members=None, data=None):
        with self.assertRaises(m.ArchiveValidationError) as ctx:
            self.inspect(members, data)
        self.assertRegex(str(ctx.exception), pattern)
        return ctx.exception


class ChecksumTest(ManifestTestCase):
    def test_sha256_known_vector(self):
        p = self.root / "abc"
        p.write_bytes(b"abc")
        self.assertEqual(m.compute_sha256(p),
                         "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")

    def test_sha256_streams_large_files(self):
        p = self.root / "big"
        data = os.urandom(3 * 1024 * 1024 + 7)
        p.write_bytes(data)
        self.assertEqual(m.compute_sha256(p), hashlib.sha256(data).hexdigest())


class ValidArchiveTest(ManifestTestCase):
    def test_multiple_csvs_with_quoting_multiline_and_lineage(self):
        a = csv_bytes([trip_row("A"), trip_row("B", start_station_name='Say "Hi", Street')])
        b = csv_bytes([trip_row("C", start_station_name="Line\nBreak"), trip_row("D")])
        manifest, files = self.inspect([
            ("nested/dir/a.csv", a), ("b.csv", b), ("README.txt", b"not data"),
            ("__MACOSX/nested/._a.csv", b"\x00\x05\x16\x07 meta"),
            ("nested/._b.csv", b"apple double"), (".hidden.csv", b"x"),
        ])
        self.assertEqual(manifest.status, m.STATUS_STAGING)
        self.assertEqual(manifest.manifest_version, m.MANIFEST_VERSION)
        self.assertEqual(manifest.total_records, 4)
        self.assertEqual(manifest.generation, manifest.sha256[:16])
        self.assertEqual(manifest.staging_prefix, f"{STAGING}/{manifest.generation}")
        self.assertEqual(manifest.raw_key, RAW_KEY)
        self.assertIn("__MACOSX/nested/._a.csv", manifest.zip_members)  # inventoried...
        by_name = {c.source_file: c for c in manifest.csv_members}
        self.assertEqual(sorted(by_name), ["a.csv", "b.csv"])  # ...but never staged
        self.assertEqual(by_name["a.csv"].member_name, "nested/dir/a.csv")
        self.assertEqual(by_name["a.csv"].row_count, 2)
        self.assertEqual(by_name["b.csv"].row_count, 2)  # one record spans two lines
        self.assertEqual(by_name["b.csv"].multiline_records, 1)
        self.assertEqual(by_name["a.csv"].headers, m.TRIP_COLUMNS)
        self.assertEqual(by_name["a.csv"].sha256, hashlib.sha256(a).hexdigest())
        self.assertEqual(by_name["a.csv"].size_bytes, len(a))
        self.assertEqual(by_name["b.csv"].staged_key, f"{manifest.staging_prefix}/b.csv")
        self.assertEqual(sorted(p.name for p in files), ["a.csv", "b.csv"])
        self.assertEqual([p.read_bytes() for p in sorted(files)], [a, b])  # exact bytes staged
        self.assertEqual(sorted(p.name for p in (self.root / "work" / "extracted").iterdir()),
                         ["a.csv", "b.csv"])
        crc = {i.filename: i.CRC for i in zipfile.ZipFile(self.root / "work" / "202601-citibike-tripdata.zip").infolist()}
        self.assertEqual(by_name["a.csv"].zip_crc32, crc["nested/dir/a.csv"])

    def test_record_count_matches_csv_reader_not_physical_lines(self):
        data = csv_bytes([trip_row("A", start_station_name="x\ny\nz"), trip_row("B")])
        manifest, _ = self.inspect([("a.csv", data)])
        logical = sum(1 for _ in csv.reader(io.StringIO(data.decode(), newline=""))) - 1
        self.assertEqual(manifest.csv_members[0].row_count, logical)
        self.assertEqual(logical, 2)
        self.assertEqual(data.count(b"\n") - 1, 4)  # what PR #41 counted

    def test_blank_lines_are_not_records(self):
        data = csv_bytes([trip_row("A")]) + b"\r\n\r\n"
        manifest, _ = self.inspect([("a.csv", data)])
        self.assertEqual(manifest.total_records, 1)

    def test_traversal_member_name_stays_in_extract_dir(self):
        manifest, files = self.inspect([("../../escape.csv", csv_bytes([trip_row()]))])
        self.assertEqual([p.resolve().parent for p in files], [(self.root / "work" / "extracted").resolve()])
        self.assertFalse((self.root / "escape.csv").exists())
        self.assertEqual(manifest.csv_members[0].source_file, "escape.csv")

    def test_json_round_trip(self):
        manifest, _ = self.inspect([("a.csv", csv_bytes([trip_row()]))])
        manifest.status = m.STATUS_READY
        manifest.csv_members[0].object_etag = "etag1"
        again = m.TripManifest.from_json(manifest.to_json())
        self.assertEqual(again, manifest)
        self.assertEqual(json.loads(manifest.to_json())["csv_dialect"]["escape"], '"')

    def test_pr41_manifest_reads_as_version_1(self):
        old = {"month": "2026-01", "source_url": "u", "archive_name": "a.zip", "size_bytes": 1,
               "sha256": "x", "zip_members": ["a.csv"], "status": "staged",
               "csv_members": [{"member_name": "a.csv", "headers": [], "row_count": 1}]}
        parsed = m.TripManifest.from_json(json.dumps(old))
        self.assertEqual((parsed.manifest_version, parsed.status), (1, "staged"))


class RejectedArchiveTest(ManifestTestCase):
    def test_not_a_zip(self):
        self.rejects("invalid ZIP", data=b"<html>Access denied</html>")

    def test_truncated_zip(self):
        data = zip_bytes([("a.csv", csv_bytes([trip_row()] * 50))])
        self.rejects("invalid ZIP", data=data[: len(data) // 2])

    def test_member_crc_failure(self):
        payload = csv_bytes([trip_row("A")])
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_STORED) as z:
            z.writestr("a.csv", payload)
        self.rejects("invalid ZIP.*CRC", data=corrupt_member_crc(out.getvalue(), payload))

    def test_crc_failure_in_a_member_that_is_not_staged(self):
        good = csv_bytes([trip_row("A")])
        notes = b"release notes " * 20
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_STORED) as z:
            z.writestr("a.csv", good)
            z.writestr("notes.txt", notes)
        self.rejects("invalid ZIP", data=corrupt_member_crc(out.getvalue(), notes))

    def test_no_csv_members(self):
        self.rejects("no trip CSV", [("README.txt", b"hello"), ("data.json", b"{}")])

    def test_only_metadata_csvs(self):
        self.rejects("no trip CSV", [("__MACOSX/data/._a.csv", b"meta"), ("._b.csv", b"meta")])

    def test_duplicate_basenames(self):
        self.rejects("same file name", [("a/trips.csv", csv_bytes([trip_row("A")])),
                                        ("b/trips.csv", csv_bytes([trip_row("B")]))])

    def test_duplicate_basenames_differing_in_case(self):
        self.rejects("same file name", [("a/Trips.csv", csv_bytes([trip_row("A")])),
                                        ("b/trips.csv", csv_bytes([trip_row("B")]))])

    def test_missing_column(self):
        cols = [c for c in m.TRIP_COLUMNS if c != "member_casual"]
        self.rejects("does not match the 13 source fields", [("a.csv", csv_bytes([trip_row()], cols))])

    def test_reordered_header(self):
        cols = list(m.TRIP_COLUMNS)
        cols[0], cols[1] = cols[1], cols[0]
        self.rejects("names and order", [("a.csv", csv_bytes([trip_row()], cols))])

    def test_extra_column(self):
        self.rejects("does not match", [("a.csv", csv_bytes([trip_row()], m.TRIP_COLUMNS + ["x"]))])

    def test_header_with_bom(self):
        self.rejects("does not match", [("a.csv", b"\xef\xbb\xbf" + csv_bytes([trip_row()]))])

    def test_one_bad_member_rejects_the_month(self):
        cols = [c for c in m.TRIP_COLUMNS if c != "end_lng"]
        self.rejects("b.csv", [("a.csv", csv_bytes([trip_row()])), ("b.csv", csv_bytes([trip_row()], cols))])

    def test_short_record(self):
        data = csv_bytes([trip_row("A")]) + b"B,classic_bike\r\n"
        self.rejects("record 2 .* 2 fields, expected 13", [("a.csv", data)])

    def test_malformed_quoting(self):
        data = csv_bytes([]) + b'A,"classic"bike,' + b",".join([b"x"] * 11) + b"\r\n"
        self.rejects("malformed CSV", [("a.csv", data)])

    def test_unterminated_quote(self):
        data = csv_bytes([]) + b'A,"classic_bike,' + b",".join([b"x"] * 11) + b"\r\n"
        self.rejects("malformed CSV|fields", [("a.csv", data)])

    def test_not_utf8(self):
        data = csv_bytes([trip_row("A", start_station_name="café")]).replace(b"caf\xc3\xa9", b"caf\xe9")
        self.rejects("not valid UTF-8", [("a.csv", data)])

    def test_header_only_month(self):
        self.rejects("no trip records", [("a.csv", csv_bytes([])), ("b.csv", csv_bytes([]))])

    def test_empty_member(self):
        self.rejects("empty file", [("a.csv", b"")])

    def test_unsafe_file_name(self):
        self.rejects("unsupported CSV file name", [("dir/trips 2026.csv", csv_bytes([trip_row()]))])


if __name__ == "__main__":
    unittest.main()
