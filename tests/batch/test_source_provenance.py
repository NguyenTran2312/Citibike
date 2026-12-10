"""F1: which staged generation a Bronze month came from, and stale or unverifiable sources."""
import unittest

from batch.utils.source_provenance import (
    ARCHIVE_KEY, GENERATION_KEY, MONTH_KEY, Snapshot, SourceIdentityError, check_source_identity,
    month_snapshot,
)


def bronze(snapshot_id, parent, ym, generation, archive="a" * 64):
    return Snapshot(snapshot_id, parent, "overwrite",
                    {MONTH_KEY: ym, GENERATION_KEY: generation, ARCHIVE_KEY: archive})


def history(*snaps):
    return {s.snapshot_id: s for s in snaps}


def manifest(ym, generation, archive="a" * 64, files=("a.csv",)):
    return {"month": ym, "generation": generation, "sha256": archive,
            "csv_members": [{"source_file": f, "staged_key": f"trip_history/staging/{ym}/{generation}/{f}"}
                            for f in files]}


class MonthSnapshotTest(unittest.TestCase):
    def test_each_month_uses_its_own_latest_load_not_the_table_head(self):
        snaps = history(bronze(1, None, "2026-03", "g3old"), bronze(2, 1, "2026-11", "g11"),
                        bronze(3, 2, "2026-03", "g3new"), bronze(4, 3, "2026-01", "g1"))
        self.assertEqual(month_snapshot(snaps, 4, "2026-03").summary[GENERATION_KEY], "g3new")
        self.assertEqual(month_snapshot(snaps, 4, "2026-11").summary[GENERATION_KEY], "g11")
        self.assertEqual(month_snapshot(snaps, 4, "2026-01").snapshot_id, 4)

    def test_only_the_pinned_ancestry_counts(self):
        # Snapshot 3 is newer but not an ancestor of the pinned snapshot 2 (e.g. rolled back).
        snaps = history(bronze(1, None, "2026-03", "g-old"), bronze(2, 1, "2026-11", "g11"),
                        bronze(3, 1, "2026-03", "g-rolled-back"))
        self.assertEqual(month_snapshot(snaps, 2, "2026-03").summary[GENERATION_KEY], "g-old")

    def test_compaction_after_the_load_is_accepted(self):
        snaps = history(bronze(1, None, "2026-03", "g3"), Snapshot(2, 1, "replace", {}))
        self.assertEqual(month_snapshot(snaps, 2, "2026-03").snapshot_id, 1)

    def test_unknown_write_after_the_load_is_unverifiable(self):
        snaps = history(bronze(1, None, "2026-03", "g3"), Snapshot(2, 1, "delete", {}))
        with self.assertRaisesRegex(SourceIdentityError, "not written by the Bronze job"):
            month_snapshot(snaps, 2, "2026-03")

    def test_month_without_a_recorded_load_is_unverifiable(self):
        snaps = history(Snapshot(1, None, "append", {}), bronze(2, 1, "2026-11", "g11"))
        with self.assertRaisesRegex(SourceIdentityError, "not written by the Bronze job"):
            month_snapshot(snaps, 2, "2026-03")
        snaps = history(bronze(2, 1, "2026-11", "g11"))  # parent 1 expired
        with self.assertRaisesRegex(SourceIdentityError, "no snapshot in the Bronze history"):
            month_snapshot(snaps, 2, "2026-03")


class SourceIdentityTest(unittest.TestCase):
    SUMMARY = {MONTH_KEY: "2026-03", GENERATION_KEY: "g1", ARCHIVE_KEY: "a" * 64}

    def test_same_generation_and_archive_is_accepted(self):
        self.assertEqual(check_source_identity("2026-03", self.SUMMARY, manifest("2026-03", "g1")), "g1")

    def test_restaged_month_is_stale(self):
        with self.assertRaisesRegex(SourceIdentityError, "re-staged after Bronze"):
            check_source_identity("2026-03", self.SUMMARY, manifest("2026-03", "g2", archive="b" * 64))

    def test_same_generation_other_archive_is_stale(self):
        with self.assertRaisesRegex(SourceIdentityError, "re-staged after Bronze"):
            check_source_identity("2026-03", self.SUMMARY, manifest("2026-03", "g1", archive="b" * 64))

    def test_missing_properties_are_unverifiable(self):
        for summary in ({MONTH_KEY: "2026-03"}, {MONTH_KEY: "2026-03", GENERATION_KEY: "", ARCHIVE_KEY: ""}):
            with self.subTest(summary=summary):
                with self.assertRaisesRegex(SourceIdentityError, "no staging generation"):
                    check_source_identity("2026-03", summary, manifest("2026-03", ""))

    def test_staged_key_outside_the_generation_is_refused(self):
        m = manifest("2026-03", "g1")
        m["csv_members"][0]["staged_key"] = "trip_history/staging/2026-03/g0/a.csv"
        with self.assertRaisesRegex(SourceIdentityError, "not under"):
            check_source_identity("2026-03", self.SUMMARY, m)


if __name__ == "__main__":
    unittest.main()
