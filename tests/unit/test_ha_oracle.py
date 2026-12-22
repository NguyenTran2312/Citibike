"""HA-01: the comparison and the project guard of tests/integration/test_ha_recovery.py."""
import os
import subprocess
import sys
import unittest
from pathlib import Path

from tests.integration.ha_oracle import differences

ROWS = [(0, 0, "a"), (0, 1, "b"), (1, 0, "c")]


class HaOracleTest(unittest.TestCase):
    def check(self, actual, expected=ROWS):
        return differences("t", expected, actual, key=2)

    def test_same_rows_in_any_order(self):
        self.assertEqual(self.check(ROWS[::-1]), [])

    def test_message_sent_twice_is_expected_once(self):
        self.assertEqual(self.check(ROWS, expected=ROWS + ROWS[:1]), [])

    def test_missing_row(self):
        self.assertEqual(self.check(ROWS[1:]), ["t: 1 missing, e.g. [(0, 0, 'a')]"])

    def test_duplicated_row(self):
        self.assertEqual(self.check(ROWS + ROWS[:1]), ["t: 1 duplicated, e.g. [(0, 0)]"])

    def test_missing_and_duplicate_with_the_right_row_count(self):
        self.assertEqual(self.check(ROWS[:2] + ROWS[:1]),
                         ["t: 1 missing, e.g. [(1, 0, 'c')]", "t: 1 duplicated, e.g. [(0, 0)]"])

    def test_changed_row(self):
        self.assertEqual(self.check([(0, 0, "x")] + ROWS[1:]),
                         ["t: 1 missing, e.g. [(0, 0, 'a')]", "t: 1 unexpected, e.g. [(0, 0, 'x')]"])

    def test_same_identity_with_two_contents(self):
        self.assertEqual(self.check(ROWS + [(0, 0, "x")]),
                         ["t: 1 unexpected, e.g. [(0, 0, 'x')]", "t: 1 duplicated, e.g. [(0, 0)]"])

    def test_empty_sides_fail(self):
        self.assertTrue(self.check([]))
        self.assertTrue(self.check([], expected=[]))


class HaGuardTest(unittest.TestCase):
    def test_other_projects_are_refused_before_anything_starts(self):
        for project in ("", "citibike", "citibike-itest-2"):
            with self.subTest(project):
                run = subprocess.run(
                    [sys.executable, "-m", "unittest", "tests.integration.test_ha_recovery"],
                    cwd=Path(__file__).parents[2], capture_output=True, text=True,
                    env={**os.environ, "COMPOSE_PROJECT_NAME": project, "PATH": ""})
                self.assertNotEqual(run.returncode, 0)
                self.assertIn("refusing to run: set COMPOSE_PROJECT_NAME=<name>-itest", run.stderr)


if __name__ == "__main__":
    unittest.main()
