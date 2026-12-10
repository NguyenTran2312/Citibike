"""BAT-09 option A: match conflicting Bronze records to record numbers of their staged CSV.

Reading and numbering the staged CSV itself is tested on Spark in test_trips_silver.py.
"""
import unittest

from batch.utils.row_numbers import RowNumberError, assign_row_numbers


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
