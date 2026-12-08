import io
"""BAT-09 option A: record numbers of conflicting ride_ids in a staged CSV."""
import csv
import tempfile
import unittest
from pathlib import Path

from batch.utils.csv_locator import located_records, Location, locate_records
from ingestion.trip_history.manifest import ArchiveValidationError, TRIP_COLUMNS, validate_csv


def trip(ride_id, start_station_name=""):
    values = [""] * len(TRIP_COLUMNS)
    values[0] = ride_id
    values[4] = start_station_name
    return values


class LocateRecordsTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, items, header=TRIP_COLUMNS):
        """items: list of 13-value lists, or None for a blank line."""
        path = self.dir / "a.csv"
        with path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(header)
            for item in items:
                if item is None:
                    f.write("\n")
                else:
                    writer.writerow(item)
        return path

    def test_record_numbers_skip_blank_lines(self):
        path = self.write([trip("A1"), None, trip("B2"), trip("A1")])
        found = locate_records(path, ["A1", "B2"])
        self.assertEqual([loc.record_number for loc in found["A1"]], [1, 3])
        self.assertEqual([loc.record_number for loc in found["B2"]], [2])

    def test_multiline_record_counts_once(self):
        path = self.write([trip("A1", start_station_name="line1\nline2"), trip("B2")])
        found = locate_records(path, ["B2"])
        # B2 is the second record, but it sits on physical line 4 (header=1, A1=2..3).
        self.assertEqual(found["B2"], [Location(record_number=2, line_number=4)])

    def test_totals_agree_with_validate_csv(self):
        items = [trip("A1", "x\ny"), None, trip("B2"), trip("C3"), None, trip("A1")]
        path = self.write(items)
        _, records, multiline = validate_csv(path, "a.csv")
        found = locate_records(path, {"A1", "B2", "C3"})
        located = sorted(loc.record_number for locs in found.values() for loc in locs)
        self.assertEqual(located, list(range(1, records + 1)))
        self.assertEqual(multiline, 1)

    def test_unknown_or_null_ids_are_absent(self):
        path = self.write([trip("A1"), trip("")])
        self.assertEqual(locate_records(path, ["ZZ"]), {})

    def test_header_mismatch_raises(self):
        path = self.write([trip("A1")], header=list(reversed(TRIP_COLUMNS)))
        with self.assertRaises(ValueError):
            locate_records(path, ["A1"])

    def test_wrong_field_count_raises(self):
        path = self.write([["A1"] * (len(TRIP_COLUMNS) - 1)])
        with self.assertRaises(ValueError):
            locate_records(path, ["A1"])
        with self.assertRaises(ArchiveValidationError):
            validate_csv(path, "a.csv")


if __name__ == "__main__":
    unittest.main()


class LocatedRecordsTest(unittest.TestCase):
    def test_record_numbers_survive_multiline_fields_and_blank_lines(self):
        def row(ride_id, rideable="classic_bike"):
            return [ride_id, rideable] + [""] * (len(TRIP_COLUMNS) - 2)

        buf = io.StringIO(newline="")
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(TRIP_COLUMNS)
        w.writerow(row("A", "multi\nline"))
        w.writerow(row("B"))
        buf.write("\n")
        w.writerow(row("C"))

        hits = located_records(buf.getvalue(), {"C"}, "f.csv")
        self.assertEqual(len(hits), 1)
        _sf, ride_id, record, values = hits[0]
        self.assertEqual((ride_id, record), ("C", 3))
        self.assertIsNone(values[2])
