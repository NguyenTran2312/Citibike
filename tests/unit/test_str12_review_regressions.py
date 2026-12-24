"""Review regressions against retained real captures; no services or skips."""
import copy
import json
import unittest
from pathlib import Path
from unittest.mock import patch

from tests.integration import test_spark_recovery as existing
from tests.integration.str12_oracle import reconcile
from tests.integration import test_str12_acceptance as acceptance

EVIDENCE = Path(__file__).resolve().parents[2] / "docs/evidence/str12/2026-12-10"
CASES = (("status", "bronze"), ("status", "silver"),
         ("information", "bronze"), ("information", "silver"))


def read(group, name):
    return json.loads((EVIDENCE / group / (name + ".json")).read_text(encoding="utf-8"))


def checkpoint_entries(value):
    """Represent the exact last files already retained in historical captures."""
    value = copy.deepcopy(value)
    for plural in ("offsets", "commits"):
        value[plural + "_entries"] = ({str(value[plural][-1]): value["last_" + plural]}
                                       if value[plural] else {})
    return value


def captured(name):
    value = read("post-commit", name)
    value["checkpoints"] = {p: checkpoint_entries(c) for p, c in value["checkpoints"].items()}
    for table in value["tables"].values():
        if table:
            table["current_snapshot_id"] = max(table["snapshots"], key=lambda s: s["timestamp_ms"])["id"]
    return value


def exercise_replay(target=None, corruption=None, batch_id=None, all_noop=False):
    identity = read("post-commit", "identity")
    case = acceptance.StreamingAcceptanceTest("test_actual_crash_after_commit_before_checkpoint_for_each_sink")
    case.root, case.tables, case.topics = identity["checkpoint_root"], identity["tables"], identity["topics"]
    case.env, case.events = {}, read("post-commit", "produced")
    case.produce = lambda *args, **kwargs: None
    case.flush = lambda: None
    case.save = lambda name, value: value
    completed = set()

    def maybe_renumber(cp):
        if batch_id is not None:
            for field in ("offsets", "commits"):
                cp[field] = [batch_id for _ in cp[field]]
                cp[field + "_entries"] = {str(batch_id): value for value in cp[field + "_entries"].values()}
        return cp

    def capture(name, feeds):
        feed = feeds[0]
        layer = "bronze" if "-bronze-" in name else "silver"
        after = "after-replay" in name
        actual_after = after and (feed, layer) in completed
        value = captured(f"{feed}-{layer}-" + ("after-replay" if actual_after else "committed-before-restart"))
        value["checkpoints"] = {p: maybe_renumber(c) for p, c in value["checkpoints"].items()}
        if after and (feed, layer) == target and corruption:
            suffix = feed if layer == "bronze" else "silver_" + feed
            cp = value["checkpoints"][case.root + "/" + suffix]
            n = cp["offsets"][-1]
            if corruption == "identity":
                cp["metadata"] = '{"id":"00000000-0000-0000-0000-000000000001"}'
            elif corruption == "path":
                cp["path"] += "-wrong"
            elif corruption == "missing_commit":
                cp["commits"], cp["commits_entries"] = [], {}
            elif corruption == "wrong_commit_id":
                cp["commits"], cp["commits_entries"] = [n + 1], {str(n + 1): cp["last_commits"]}
            elif corruption == "invalid_commit":
                cp["commits_entries"][str(n)] = "v0\nnot-json"
            elif corruption == "source":
                lines = cp["offsets_entries"][str(n)].splitlines()
                boundary = json.loads(lines[-1])
                if layer == "bronze":
                    topic = next(iter(boundary))
                    partition = next(iter(boundary[topic]))
                    boundary[topic][partition] += 1
                else:
                    boundary["position"] += 1
                lines[-1] = json.dumps(boundary)
                cp["offsets_entries"][str(n)] = "\n".join(lines)
        return value

    def checkpoint(action, path):
        suffix = path.rsplit("/", 1)[-1]
        layer = "silver" if suffix.startswith("silver_") else "bronze"
        feed = suffix[len("silver_"):] if layer == "silver" else suffix
        return maybe_renumber(checkpoint_entries(read("post-commit", f"{feed}-{layer}-uncommitted")["checkpoint"]))

    def restart(name, job):
        for feed, layer in CASES:
            if not all_noop and name.endswith(feed + "-" + layer) and ((feed, layer) != target or corruption is not None):
                completed.add((feed, layer))
        return "SCRIPTED RESTART"

    case.capture = capture
    with patch.object(existing, "spark", side_effect=lambda *args, **kwargs:
                      (137, "STR12_AFTER_COMMIT " + kwargs["env"]["STR12_CRASH_TABLE"], None)), \
         patch.object(existing, "helper", side_effect=checkpoint), \
         patch.object(existing, "run_ok", side_effect=restart) as normal_restart:
        case.test_actual_crash_after_commit_before_checkpoint_for_each_sink()
        return normal_restart.call_count


class ReviewRegressionTest(unittest.TestCase):
    def test_ten_bronze_business_and_diagnostic_corruptions_are_rejected(self):
        identity, events = read("four-query", "identity"), read("four-query", "produced")
        cap = read("four-query", "after-recovery")
        for feed, names in identity["tables"].items():
            bronze, silver = cap["tables"][names["bronze"]]["rows"], cap["tables"][names["silver"]]["rows"]
            for field in ("station_id", "poll_id", "collected_at", "dq_error_type", "dq_error_message"):
                changed = copy.deepcopy(bronze)
                changed[0][field] = "2026-11-22T00:00:00Z" if field == "collected_at" else "REVIEW_CORRUPTION"
                with self.subTest(feed=feed, field=field), self.assertRaises(AssertionError):
                    reconcile(events[feed], changed, silver, feed)

    def test_ingestion_lineage_corruptions_are_rejected_for_both_feeds(self):
        identity, events = read("four-query", "identity"), read("four-query", "produced")
        cap = read("four-query", "after-recovery")
        for feed, names in identity["tables"].items():
            bronze, silver = cap["tables"][names["bronze"]]["rows"], cap["tables"][names["silver"]]["rows"]
            for value in (None, "2026-12-01T00:00:00Z"):
                changed = copy.deepcopy(silver)
                changed[0]["bronze_ingested_at"] = value
                with self.subTest(feed=feed, value=value), self.assertRaises(AssertionError):
                    reconcile(events[feed], bronze, changed, feed)
            winner = silver[0]
            index = next(i for i, row in enumerate(bronze)
                         if (row["kafka_partition"], row["kafka_offset"]) == (winner["kafka_partition"], winner["kafka_offset"]))
            for value in (None, "2026-12-01T00:00:00Z"):
                changed = copy.deepcopy(bronze)
                changed[index]["ingested_at"] = value
                with self.subTest(feed=feed, bronze_clock=value), self.assertRaises(AssertionError):
                    reconcile(events[feed], changed, silver, feed)

    def test_invalid_diagnostics_are_required_without_exact_phrase_matching(self):
        identity, events = read("four-query", "identity"), read("four-query", "produced")
        cap = read("four-query", "after-recovery")
        for feed, names in identity["tables"].items():
            bronze, silver = cap["tables"][names["bronze"]]["rows"], cap["tables"][names["silver"]]["rows"]
            for index, row in enumerate(bronze):
                if row["dq_is_valid"]:
                    continue
                for message in (None, "", "unrelated diagnostic"):
                    changed = copy.deepcopy(bronze)
                    changed[index]["dq_error_message"] = message
                    with self.subTest(feed=feed, kind=row["dq_error_type"], message=message), self.assertRaises(AssertionError):
                        reconcile(events[feed], changed, silver, feed)
                changed = copy.deepcopy(bronze)
                changed[index]["dq_error_message"] = ("Invalid JSON received" if row["dq_error_type"] == "PARSE_ERROR"
                                                       else ("num_bikes_available cannot be negative" if feed == "status"
                                                             else "lat violates the allowed range"))
                self.assertEqual(reconcile(events[feed], changed, silver, feed)["status"], "PASS")

    def test_noop_status_bronze_is_rejected(self):
        with self.assertRaises(AssertionError):
            exercise_replay(("status", "bronze"))

    def test_noop_status_silver_is_rejected(self):
        with self.assertRaises(AssertionError):
            exercise_replay(("status", "silver"))

    def test_noop_information_bronze_is_rejected(self):
        with self.assertRaises(AssertionError):
            exercise_replay(("information", "bronze"))

    def test_noop_information_silver_is_rejected(self):
        with self.assertRaises(AssertionError):
            exercise_replay(("information", "silver"))

    def test_archived_completed_replays_are_accepted(self):
        self.assertEqual(exercise_replay(), len(CASES))

    def test_checkpoint_identity_commit_and_source_corruptions_are_rejected(self):
        for target in CASES:
            for corruption in ("identity", "path", "missing_commit", "wrong_commit_id", "invalid_commit", "source"):
                with self.subTest(case=target, corruption=corruption), self.assertRaises(AssertionError):
                    exercise_replay(target, corruption)

    def test_replay_batch_id_is_derived_instead_of_assumed_zero(self):
        self.assertEqual(exercise_replay(batch_id=17), len(CASES))
