"""BAT-08 / BAT-09: dedup of identical Bronze records and split of conflicting ride_ids."""
import unittest


from batch.utils.conflict_audit import conflict_fields_by_ride
from batch.utils.trip_dedup import split_duplicates
from ingestion.trip_history.manifest import TRIP_COLUMNS
from tests.batch import spark_support

SCHEMA = ", ".join(f"{c} STRING" for c in TRIP_COLUMNS) + ", source_month STRING, source_file STRING"
DEFAULTS = {c: f"v-{c}" for c in TRIP_COLUMNS}


def bronze_row(ride_id, source_file="a.csv", source_month="2026-01", **overrides):
    values = dict(DEFAULTS, ride_id=ride_id, **overrides)
    return tuple(values[c] for c in TRIP_COLUMNS) + (source_month, source_file)


class TripDedupTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_support.session()

    def frame(self, rows):
        return self.spark.createDataFrame(rows, SCHEMA)

    def fields(self, conflicts):
        """conflict_fields as the job computes them, from the collected conflicting records."""
        rows = conflicts.collect()
        return conflict_fields_by_ride((r["ride_id"], tuple(r[c] for c in TRIP_COLUMNS)) for r in rows)

    def test_identical_records_collapse_to_one(self):
        rows = [bronze_row("R1", source_file="a.csv"), bronze_row("R1", source_file="b.csv")]
        kept, conflicts, rejected = split_duplicates(self.frame(rows))
        self.assertEqual(kept.count(), 1)
        self.assertEqual(conflicts.count(), 0)
        self.assertEqual(rejected.count(), 0)
        self.assertEqual(kept.collect()[0].source_file, "a.csv")  # deterministic choice

    def test_conflicting_records_are_excluded_and_audited(self):
        rows = [
            bronze_row("R1", source_file="a.csv"),
            bronze_row("R1", source_file="b.csv", start_station_name="other"),
        ]
        kept, conflicts, _ = split_duplicates(self.frame(rows))
        self.assertEqual(kept.count(), 0)
        self.assertEqual(conflicts.count(), 2)
        self.assertEqual(self.fields(conflicts), {"R1": "start_station_name"})

    def test_multiple_differing_fields_are_all_listed(self):
        rows = [
            bronze_row("R1"),
            bronze_row("R1", start_station_name="x", end_lat="9.9"),
        ]
        _, conflicts, _ = split_duplicates(self.frame(rows))
        self.assertEqual(self.fields(conflicts), {"R1": "start_station_name,end_lat"})

    def test_null_and_empty_string_are_different_values(self):
        rows = [
            bronze_row("R1", start_station_name=None),
            bronze_row("R1", start_station_name=""),
        ]
        kept, conflicts, _ = split_duplicates(self.frame(rows))
        self.assertEqual(kept.count(), 0)
        self.assertEqual(conflicts.count(), 2)

    def test_null_and_sentinel_like_literals_conflict_on_that_field(self):
        """F5: NULL against a literal that looks like a NULL marker is a real difference."""
        for literal in ("\u0000NULL", "NULL", "null", ""):
            with self.subTest(literal=literal):
                rows = [bronze_row("R1", end_station_id=None),
                        bronze_row("R1", end_station_id=literal, source_file="b.csv")]
                kept, conflicts, _ = split_duplicates(self.frame(rows))
                self.assertEqual(kept.count(), 0)
                self.assertEqual(self.fields(conflicts), {"R1": "end_station_id"})

    def test_null_station_id_is_kept(self):
        rows = [bronze_row("R1", start_station_id=None)]
        kept, conflicts, rejected = split_duplicates(self.frame(rows))
        self.assertEqual(kept.count(), 1)
        self.assertIsNone(kept.collect()[0].start_station_id)
        self.assertEqual(conflicts.count(), 0)
        self.assertEqual(rejected.count(), 0)

    def test_missing_ride_id_is_rejected(self):
        rows = [bronze_row(None), bronze_row("   "), bronze_row("R2")]
        kept, conflicts, rejected = split_duplicates(self.frame(rows))
        self.assertEqual(rejected.count(), 2)
        self.assertEqual([r.ride_id for r in kept.collect()], ["R2"])
        self.assertEqual(conflicts.count(), 0)

    def test_split_is_stable_on_rerun(self):
        rows = [bronze_row("R1"), bronze_row("R1"), bronze_row("R2", start_lat="1.0"),
                bronze_row("R2", start_lat="2.0")]
        first = split_duplicates(self.frame(rows))
        second = split_duplicates(self.frame(rows))
        for a, b in zip(first, second):
            self.assertEqual(sorted(map(tuple, a.collect())), sorted(map(tuple, b.collect())))


if __name__ == "__main__":
    unittest.main()
