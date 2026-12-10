"""F5 / contracts 1.1: conflict_fields of the conflict audit (pure Python)."""
import unittest

from batch.utils.conflict_audit import AUDIT_COLUMNS, conflict_fields, conflict_fields_by_ride
from ingestion.trip_history.manifest import TRIP_COLUMNS

BASE = {c: f"v-{c}" for c in TRIP_COLUMNS}


def values(**overrides):
    row = dict(BASE, **overrides)
    return tuple(row[c] for c in TRIP_COLUMNS)


class ConflictFieldsTest(unittest.TestCase):
    def test_audit_has_the_nine_contract_columns(self):
        self.assertEqual(AUDIT_COLUMNS, [
            "ride_id", "record_hash", "source_month", "source_file", "row_number",
            "detected_at", "conflict_fields", "resolution_status", "resolution_reason"])

    def test_identical_records_have_no_conflict_field(self):
        self.assertEqual(conflict_fields([values(), values()]), "")

    def test_every_differing_column_is_listed_in_source_order(self):
        got = conflict_fields([values(), values(end_lat="9", rideable_type="x", member_casual="c")])
        self.assertEqual(got, "rideable_type,end_lat,member_casual")

    def test_null_differs_from_any_literal(self):
        """The previous Spark version mapped NULL to the sentinel "\\u0000NULL", so a source
        value equal to that sentinel was reported as no difference."""
        for literal in ("\u0000NULL", "NULL", "null", "", "None"):
            with self.subTest(literal=literal):
                self.assertEqual(conflict_fields([values(start_station_id=None),
                                                  values(start_station_id=literal)]),
                                 "start_station_id")

    def test_null_against_null_is_no_difference(self):
        self.assertEqual(conflict_fields([values(start_station_id=None), values(start_station_id=None)]), "")

    def test_a_field_differing_in_only_one_of_three_records_is_listed(self):
        rows = [values(), values(), values(end_station_name=None)]
        self.assertEqual(conflict_fields(rows), "end_station_name")

    def test_fields_are_computed_per_ride_id(self):
        got = conflict_fields_by_ride([
            ("A", values(ride_id="A")), ("A", values(ride_id="A", start_lat=None)),
            ("B", values(ride_id="B", end_lng="1")), ("B", values(ride_id="B", end_lng="2")),
        ])
        self.assertEqual(got, {"A": "start_lat", "B": "end_lng"})


if __name__ == "__main__":
    unittest.main()
