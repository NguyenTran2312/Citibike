import unittest

from tests.integration.str12_run import source_changes, test_result


class ProvenanceRunnerTest(unittest.TestCase):
    def test_success_requires_nonempty_completed_suite(self):
        self.assertTrue(test_result("Ran 9 tests in 10.5s\n\nOK\n")["valid"])
        self.assertFalse(test_result("Ran 0 tests in 0.0s\n\nOK\n")["valid"])
        self.assertFalse(test_result("incomplete run")["valid"])

    def test_skipped_or_failed_runs_are_rejected(self):
        self.assertFalse(test_result("Ran 0 tests in 0.0s\n\nOK (skipped=1)\n")["valid"])
        self.assertFalse(test_result("Ran 4 tests in 1.1s\n\nOK (skipped=1)\n")["valid"])
        self.assertFalse(test_result("Ran 4 tests in 1.1s\n\nFAILED (failures=1)\n")["valid"])

    def test_added_removed_or_modified_source_is_detected(self):
        self.assertEqual(source_changes({"a": "one", "b": "two"}, {"b": "changed", "c": "new"}), ["a", "b", "c"])

    def test_unchanged_source_is_accepted(self):
        self.assertEqual(source_changes({"a": {"bytes": 1, "sha256": "x"}}, {"a": {"bytes": 1, "sha256": "x"}}), [])
