"""Fail-closed evidence parsing and provenance checks; no Docker or fake runtime PASS."""
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("_test_feasibility", ROOT/"tests/integration/air02_feasibility.py")
M = importlib.util.module_from_spec(spec)
spec.loader.exec_module(M)


class EvidenceGuards(unittest.TestCase):
    def store(self, directory, raw=b'{"value":1}', name="artifact.json"):
        root = Path(directory)
        (root/name).write_bytes(raw)
        index = root/"index.json"
        index.write_text(json.dumps({"artifacts": {name: hashlib.sha256(raw).hexdigest()}}))
        return M.Store(index)

    def test_business_failure_diagnostic_does_not_override_successful_suite(self):
        self.assertEqual(M.unittest_count("FAILED 1/3 months: negative-test-input\nRan 501 tests in 50.0s\n\nOK\n"), 501)

    def test_final_failed_skipped_or_zero_suite_cannot_be_hidden_by_prior_ok(self):
        for tail in ("Ran 5 tests in 1.0s\n\nFAILED (failures=1)\n", "Ran 5 tests in 1.0s\n\nOK (skipped=1)\n", "Ran 0 tests in 0.0s\n\nOK\n"):
            with self.subTest(tail=tail), self.assertRaises(ValueError):
                M.unittest_count("Ran 5 tests in 1.0s\n\nOK\n"+tail)

    def test_missing_corrupt_and_unlisted_evidence_never_loads(self):
        with tempfile.TemporaryDirectory() as directory:
            store = self.store(directory)
            self.assertEqual(store.json("artifact.json"), {"value": 1})
            with self.assertRaises(ValueError): store.json("not-pinned.json")
            (Path(directory)/"artifact.json").write_text('{"value":2}')
            fresh = M.Store(Path(directory)/"index.json")
            with self.assertRaisesRegex(ValueError, "hash mismatch"): fresh.verify_all()
            (Path(directory)/"artifact.json").unlink()
            with self.assertRaises(ValueError): M.Store(Path(directory)/"index.json").json("artifact.json")

    def test_duplicate_keys_and_nonfinite_json_rejected(self):
        for raw in (b'{"state":"BLOCKED","state":"PASS"}', b'{"age":NaN}', b'{"age":Infinity}'):
            with self.subTest(raw=raw), self.assertRaises(ValueError): M.parse(raw)

    def test_path_escape_absolute_and_symlink_rejected(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as other:
            root = Path(directory); outside = Path(other)/"foreign.json"; outside.write_bytes(b'{}')
            for name in ("../foreign.json", str(outside), "unsafe\\foreign.json"):
                index = root/"index.json"; index.write_text(json.dumps({"artifacts": {name: hashlib.sha256(b'{}').hexdigest()}}))
                with self.subTest(name=name), self.assertRaises(ValueError): M.Store(index).read(name)
            (root/"linked.json").symlink_to(outside)
            index.write_text(json.dumps({"artifacts": {"linked.json": hashlib.sha256(b'{}').hexdigest()}}))
            with self.assertRaises(ValueError): M.Store(index).read("linked.json")

    def test_empty_partial_and_missing_event_lifecycles_fail_closed(self):
        for raw in (b'', b'{"Action":"create"}', b'{}\n'):
            with tempfile.TemporaryDirectory() as directory:
                store = self.store(directory, raw, "events.jsonl")
                with self.subTest(raw=raw), self.assertRaises((ValueError, KeyError)):
                    M.lifecycle(store, "events.jsonl", "owned-itest", "exact-run", 1)

    def test_negative_control_rejects_even_one_actual_dispatch(self):
        raw = json.dumps({"Action": "create", "Actor": {"Attributes": {}}}).encode()+b'\n'
        with tempfile.TemporaryDirectory() as directory:
            store = self.store(directory, raw, "events.jsonl")
            with self.assertRaisesRegex(ValueError, "unexpected container dispatch"):
                M.lifecycle(store, "events.jsonl", "owned-itest", "run", 0, zero=True)

    def test_metadata_nonterminal_is_not_hidden_by_physical_idle(self):
        base = {key: [] for key in ("unpaused", "active_runs", "nonterminal_tis", "containers", "batch_apps")}
        base.update(intent=None, processes={"processes": [], "unknown": []})
        M.full_quiescence(base)
        for key in ("unpaused", "active_runs", "nonterminal_tis", "containers", "batch_apps"):
            with self.subTest(key=key), self.assertRaises(ValueError): M.full_quiescence(dict(base, **{key: ["not-idle"]}))
        with self.assertRaises(ValueError): M.full_quiescence(dict(base, processes={"processes": [], "unknown": [55]}))

    def test_report_is_evaluated_at_real_admission_not_review_time(self):
        report = {"report_id": "real", "observed_at": "2026-12-21T12:00:00+00:00",
                  "domains": {"physical": {"quota_observed_at": "2026-12-21T11:59:50+00:00"}}}
        proof = {"verdict": "PASS", "stage": "spark_silver", "report_id": "real",
                 "report_sha256": M.digest(report), "checked_at": "2026-12-21T12:03:00+00:00"}
        M.fresh_proof(proof, report, "spark_silver")
        for changed in ({"checked_at": "2026-12-21T12:05:01+00:00"}, {"checked_at": "2026-12-21T11:59:30+00:00"},
                        {"stage": "spark_bronze"}, {"report_id": "stale"}, {"report_sha256": "0"*64}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                M.fresh_proof(dict(proof, **changed), report, "spark_silver")

    def test_candidate_and_actual_image_identity_checked_before_component_validators(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); (root/"infra/airflow").mkdir(parents=True)
            code = root/"infra/airflow/code.py"; code.write_text("# original")
            source = M.candidate_manifest(root)
            artifact = root/"evidence.json"; artifact.write_text('{}')
            index = root/"index.json"
            value = {"contract_version": 1, "project": "owned-itest", "candidate_source_files": source,
                     "runtime_identity": {"project": "owned-itest", "images": {"image": "current"}},
                     "artifacts": {artifact.name: M.file_sha(artifact)}}
            index.write_text(json.dumps(value))
            with self.assertRaisesRegex(ValueError, "actual current"):
                M.verify(index, {"project": "owned-itest", "images": {"image": "different"}}, root)
            code.write_text("# changed")
            with self.assertRaisesRegex(ValueError, "candidate manifest drift"):
                M.verify(index, value["runtime_identity"], root)

    def test_source_binding_rejects_changed_and_missing_required_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); p = root/"module.py"; p.write_text("# source")
            binding = {p.name: M.file_sha(p)}
            M.source_binding(binding, root, [p.name])
            with self.assertRaises(ValueError): M.source_binding(binding, root, ["missing.py"])
            p.write_text("# newer")
            with self.assertRaisesRegex(ValueError, "source drift"): M.source_binding(binding, root)


if __name__ == "__main__":
    unittest.main()
