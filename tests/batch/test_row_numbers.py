"""BAT-09 option A: record numbers of conflicting Bronze rows, and the CSV-to-Bronze match."""
import tempfile
import unittest
from pathlib import Path

from batch.utils.csv_locator import locate_records, records_by_id
from batch.utils.row_numbers import RowNumberError, assign_row_numbers
from ingestion.trip_history.manifest import TRIP_COLUMNS

HEADER = ",".join(TRIP_COLUMNS)


def csv_text(*records):
    return HEADER + "\n" + "".join(records)


def line(ride_id, station="s", lat="1.0"):
    values = [ride_id, "classic_bike", "2026-01-01 00:00:00", "2026-01-01 00:10:00",
              station, "7", "end", "8", lat, "2", "3", "4", "member"]
    return ",".join(values) + "\n"


class ReadRecordsTest(unittest.TestCase):
    def test_empty_fields_become_null_and_numbers_skip_blanks(self):
        text = csv_text(line("A1", station=""), "\n", line("B2"))
        found = records_by_id(text, ["A1", "B2"])
        self.assertEqual(found["A1"][0][0], 1)
        self.assertIsNone(found["A1"][0][1][4])          # start_station_name "" -> NULL
        self.assertEqual(found["B2"][0][0], 2)            # blank line not counted

    def test_same_numbers_as_file_locator(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "a.csv"
            path.write_text(csv_text(line("A1"), "\n", line("A1", station="x"), line("B2")),
                            encoding="utf-8")
            by_file = locate_records(path, ["A1", "B2"])
            by_text = records_by_id(path.read_text(encoding="utf-8"), ["A1", "B2"])
        self.assertEqual([loc.record_number for loc in by_file["A1"]],
                         [n for n, _ in by_text["A1"]])
        self.assertEqual([loc.record_number for loc in by_file["B2"]],
                         [n for n, _ in by_text["B2"]])


class AssignRowNumbersTest(unittest.TestCase):
    V1 = ("A1", "x", None)
    V2 = ("A1", "y", "")

    def test_each_conflicting_record_gets_its_number(self):
        located = {("a.csv", "A1"): [(1, self.V1), (3, self.V2)]}
        conflicts = [("r1", "a.csv", "A1", self.V2), ("r2", "a.csv", "A1", self.V1)]
        self.assertEqual(assign_row_numbers(conflicts, located), {"r1": 3, "r2": 1})

    def test_identical_values_take_distinct_numbers(self):
        located = {("a.csv", "A1"): [(2, self.V1), (5, self.V1)]}
        conflicts = [("r1", "a.csv", "A1", self.V1), ("r2", "a.csv", "A1", self.V1)]
        self.assertEqual(sorted(assign_row_numbers(conflicts, located).values()), [2, 5])

    def test_value_missing_from_csv_fails(self):
        located = {("a.csv", "A1"): [(1, self.V1)]}
        conflicts = [("r1", "a.csv", "A1", self.V2)]
        with self.assertRaises(RowNumberError):
            assign_row_numbers(conflicts, located)

    def test_staged_record_without_bronze_row_fails(self):
        located = {("a.csv", "A1"): [(1, self.V1), (2, self.V2)]}
        conflicts = [("r1", "a.csv", "A1", self.V1)]
        with self.assertRaises(RowNumberError):
            assign_row_numbers(conflicts, located)

    def test_file_not_in_manifest_fails(self):
        with self.assertRaises(RowNumberError):
            assign_row_numbers([("r1", "missing.csv", "A1", self.V1)], {})


if __name__ == "__main__":
    unittest.main()
