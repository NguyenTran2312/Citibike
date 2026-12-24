"""Gate B selector verifier must recompute verdicts and fail closed on weak evidence."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("_test_matrix_evidence", ROOT/"tests/integration/air02_matrix_evidence.py")
M = importlib.util.module_from_spec(spec)
spec.loader.exec_module(M)
PROJECT = "owned-itest"


def event(action, at, name="job", run="r1", project=PROJECT, code="0"):
    attrs = {"name": name, "com.docker.compose.project": project, "com.docker.compose.oneoff": "True",
             "org.citibike.airflow.run_id": run}
    if action == "die":
        attrs["exitCode"] = code
    return {"Action": action, "timeNano": at, "Actor": {"Attributes": attrs}}


def witness(at):
    return {"Action": "exec_die: x", "timeNano": at, "Actor": {"Attributes": {}}}


def job(start, name="job", **kw):
    return [event("create", start, name, **kw), event("start", start+1, name, **kw), event("die", start+5, name, **kw)]


def quiet():
    return {"paused": True, "active_runs": 0, "pending_present": False, "active_oneoffs": [], "batch_apps": [],
            "unsafe_unpaused_dags": [], "metadata": {"r1": {"run_state": "success", "nonterminal_tis": [], "other_active_runs": []}},
            "processes": [{"owned_processes": [], "unknown_task_pids": [], "unknown_process_visibility": []}]}


class Events(unittest.TestCase):
    def test_complete_serial_lifecycles_pass(self):
        rows = [witness(1)] + job(10) + job(20, "second") + [witness(30)]
        self.assertEqual(set(M.jobs(rows, PROJECT, {"r1"}, 2)), {"job", "second"})

    def test_overlap_partial_duplicate_foreign_missing_and_gap_are_rejected(self):
        bad = {"overlap": [witness(1)] + job(10) + job(12, "second") + [witness(30)],
               "partial": [witness(1)] + job(10)[:2] + job(20, "second") + [witness(30)],
               "duplicate": [witness(1)] + job(10) + job(10)[:1] + job(20, "second") + [witness(30)],
               "foreign run": [witness(1)] + job(10) + job(20, "second", run="other") + [witness(30)],
               "foreign project": [witness(1)] + job(10) + job(20, "second", project="citibike") + [witness(30)],
               "missing": [witness(1)] + job(10) + [witness(30)],
               "collector stopped early": [witness(1)] + job(10) + job(20, "second"),
               "empty": []}
        for name, rows in bad.items():
            with self.subTest(name), self.assertRaises(ValueError):
                M.jobs(rows, PROJECT, {"r1"}, 2)

    def test_unexpected_dispatch_in_zero_job_case_is_rejected(self):
        with self.assertRaises(ValueError):
            M.jobs([witness(1)] + job(10) + [witness(30)], PROJECT, {"r1"}, 0)


class States(unittest.TestCase):
    def tasks(self, failed):
        at = M.TASKS.index(failed)
        return {t: {"state": "failed" if t in (failed, "pipeline_summary") else "success" if n < at else "upstream_failed"}
                for n, t in enumerate(M.TASKS)}

    def test_failure_blocks_downstream_and_summary(self):
        for failed in ("validate_parameters", "download_trip_history", "spark_bronze", "spark_silver"):
            M.blocked_downstream(self.tasks(failed), failed)

    def test_masked_summary_or_started_downstream_is_rejected(self):
        for task, state in (("pipeline_summary", "success"), ("verify_silver_publication", "success"), ("spark_silver", "skipped")):
            tasks = self.tasks("spark_bronze")
            tasks[task]["state"] = state
            with self.subTest(task), self.assertRaises(ValueError):
                M.blocked_downstream(tasks, "spark_bronze")

    def test_only_complete_quiescence_is_accepted(self):
        M.quiet(quiet())
        changes = [("paused", False), ("active_runs", 1), ("pending_present", True), ("pending_present", None),
                   ("active_oneoffs", ["x"]), ("batch_apps", None), ("metadata", {})]
        for key, value in changes:
            state = quiet()
            state[key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                M.quiet(state)
        for key in ("batch_apps", "unsafe_unpaused_dags"):
            state = quiet()
            del state[key]
            with self.subTest(missing=key), self.assertRaises(ValueError):
                M.quiet(state)
        for change in ({"run_state": "running"}, {"nonterminal_tis": ["spark_silver"]}):
            state = copy.deepcopy(quiet())
            state["metadata"]["r1"].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                M.quiet(state)


class Binding(unittest.TestCase):
    HELPER = "tests/integration/air02_gateb_controls.py"

    def evidence(self, directory, variants=None):
        root = Path(directory)
        for name, raw in ((M.CORE, b"core"), (self.HELPER, b"new helper")):
            (root/name).parent.mkdir(parents=True, exist_ok=True)
            (root/name).write_bytes(raw)
        (root/"old.py").write_bytes(b"old helper")
        index = root/"index.json"
        index.write_text(json.dumps({"artifacts": {"old.py": self.sha(b"old helper")}, "source_variants": variants or {}}))
        return M.Evidence(M.F.Store(index), root, PROJECT)

    @staticmethod
    def sha(raw):
        return hashlib.sha256(raw).hexdigest()

    def test_archived_test_helper_variant_is_allowed_only_when_pinned(self):
        old = self.sha(b"old helper")
        with tempfile.TemporaryDirectory() as directory:
            mapping = {M.CORE: self.sha(b"core"), self.HELPER: old}
            self.evidence(directory, {self.HELPER: {old: "old.py"}}).bind(mapping)
            with self.assertRaisesRegex(ValueError, "source drift"):
                self.evidence(directory).bind(mapping)
            with self.assertRaisesRegex(ValueError, "source drift"):
                self.evidence(directory, {self.HELPER: {old: "unpinned.py"}}).bind(mapping)

    def test_runtime_source_can_never_use_a_variant(self):
        old = self.sha(b"old helper")
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "source drift"):
                self.evidence(directory, {M.CORE: {old: "old.py"}}).bind({M.CORE: old})
            with self.assertRaisesRegex(ValueError, "incomplete"):
                self.evidence(directory).bind({self.HELPER: self.sha(b"new helper")})


class Memory:
    """In-memory evidence store with the same read interface as the pinned one."""
    def __init__(self, cases, files):
        self.index, self.pins = {"cases": cases}, files

    def read(self, name):
        M.need(name in self.pins, "unbound/missing artifact: " + name)
        return self.pins[name].encode()

    def json(self, name):
        return json.loads(self.read(name))

    def events(self, name):
        return [json.loads(line) for line in self.read(name).splitlines()]


def lines(rows, prefix=""):
    return "".join(prefix + json.dumps(row) + "\n" for row in rows)


def at(second):
    return "2026-12-22T05:00:%02d+00:00" % second


def nano(second):
    return int(M.F.stamp(at(0)).timestamp() + second) * 10**9


def oneoff(second, name, task):
    rows = [event("create", nano(second), name), event("start", nano(second)+1, name), event("die", nano(second)+2, name)]
    for row in rows:
        row["Actor"]["Attributes"]["org.citibike.airflow.task_id"] = task
    return rows


def snapshot(failed=None, tries=1, run="r1"):
    at_index = M.TASKS.index(failed) if failed else len(M.TASKS)
    tasks = {t: {"state": "success" if not failed or n < at_index else
                 "failed" if t in (failed, "pipeline_summary") else "upstream_failed", "try_number": tries}
             for n, t in enumerate(M.TASKS)}
    return {"run_id": run, "state": "failed" if failed else "success", "tasks": tasks,
            "lineage": {"verdict": "STALE" if failed else "PASS"}}


def refusal(*reasons, exit_code=65, classification="BLOCKED"):
    return {"exit": exit_code, "run_id": "r1", "attempt": 1, "result": {
        "job": "silver-status", "launcher_exit": exit_code, "classification": classification, "notes": list(reasons),
        "started_at": at(10), "ended_at": at(12)}}


class RawEvidence(unittest.TestCase):
    """A recorded PASS label must not survive contradicting raw evidence."""
    def check(self, method, cases, files, change=None):
        files = {name: copy.deepcopy(value) for name, value in files.items()}
        if change:
            change(files)
        text = {n: v if isinstance(v, str) else lines(v) if n.endswith(".jsonl") else json.dumps(v) for n, v in files.items()}
        evidence = M.Evidence(Memory(cases, text), ROOT, PROJECT)
        evidence.bind = lambda mapping: None
        return getattr(evidence, method)()

    def rejects(self, method, build, changes):
        cases, files = build()
        self.check(method, cases, files)
        for name, change in changes.items():
            with self.subTest(name), self.assertRaises((ValueError, KeyError)):
                self.check(method, cases, files, change)

    def stale(self):
        refs = [{"bronze": "1", "silver": "1"}, {"bronze": "1", "silver": "1"}, {"bronze": "1", "silver": "2"}]
        result = dict(refusal("resource admission unavailable: " + M.STALE)["result"],
                      service="spark-batch-silver", exit_code=None)
        files = {"s/summary.json": {"verdict": "PASS", "source_files": {}}, "s/final-current-quiescence.json": quiet(),
                 "s/authority.json": {"runs": {"r1": {}}},
                 "s/stale-attempt-log.json": [{"attempt": 3, "results": [result]}],
                 "s/timeline.jsonl": [snapshot("spark_silver", 3), snapshot(None, 4)],
                 "s/events.jsonl": [witness(nano(1))] + oneoff(20, "silver", "spark_silver")
                 + oneoff(30, "gate", "verify_silver_publication") + [witness(nano(40))]}
        for n, ref in enumerate(refs):
            files["s/command-%04d.stdout" % n] = "GATEB_DATA " + json.dumps(
                {"business": {"silver": ["row"]}, "schemas": {}, "refs": ref}) + "\n"
        return {"stale-writer": "s"}, files

    def test_stale_writer(self):
        def data(business):
            def change(files):
                files["s/command-0002.stdout"] = "GATEB_DATA " + json.dumps(
                    {"business": business, "schemas": {}, "refs": {"bronze": "1", "silver": "2"}}) + "\n"
            return change
        self.rejects("stale_writer", self.stale, {
            "final snapshot failed": lambda f: f["s/timeline.jsonl"][1].update(state="failed"),
            "refusal exited 0": lambda f: f["s/stale-attempt-log.json"][0]["results"][0].update(launcher_exit=0),
            "another reason": lambda f: f["s/stale-attempt-log.json"][0]["results"][0].update(notes=["other"]),
            "final data emptied": data({}), "final data differs": data({"silver": ["other"]}),
            "dispatch before refusal": lambda f: f.update({"s/events.jsonl": [witness(nano(1))]
                + oneoff(5, "silver", "spark_silver") + oneoff(30, "gate", "verify_silver_publication") + [witness(nano(40))]}),
            "collector started late": lambda f: f["s/events.jsonl"].pop(0)})

    def test_final_snapshot_decides_older_cases(self):
        def build(method, extra, snap, jobs):
            events = [witness(nano(1))]
            for n in range(jobs):
                events += oneoff(5*(n+1), "j%d" % n, "gate")
            files = {"o/summary.json": {"verdict": "PASS", "source_files": {}, "runs": ["r1"], "completed_phases": M.CLEAR_PHASES},
                     "o/final-current-quiescence.json": quiet(), "o/r1-latest.json": snap,
                     "o/events.jsonl": events + [witness(nano(59))], "o/baseline-pinned-data.json": {"business": {}},
                     "o/final-pinned-data.json": {"business": {}}, **extra}
            return lambda: ({method: "o"}, files)

        results = [{"case": c, "verdict": "PASS", "returncode": 1, "dagrun_created": False} for c in sorted(M.PARAMETERS)]
        diagnostic = {"result": {"status": {"state": "PARTIAL"}, "exit_code": 1}, "publication_predicate_passed": False,
                      "context": {"run_id": "d1"}}
        failed = {"final snapshot failed": lambda f: f["o/r1-latest.json"].update(state="failed")}
        self.rejects("same_run_clear", build("same-run-clear", {}, snapshot(), 6), failed)
        self.rejects("partial", build("partial", {"o/actual-partial-diagnostic.json": diagnostic}, snapshot(), 6), failed)
        self.rejects("parameters", build("parameters", {"o/parameter-results.json": results},
                                         snapshot("validate_parameters"), 0), {
            "unknown key accepted": lambda f: f["o/r1-latest.json"].update(state="success"),
            "downstream started": lambda f: f["o/r1-latest.json"]["tasks"]["spark_bronze"].update(state="success")})

    def persistence(self):
        both = {**M.PERSISTENCE, **M.DISPATCHING}
        cases = {name: {"verdict": "PASS", "attempts": [refusal(*r) for r in reasons]} for name, reasons in both.items()}
        for name in M.DISPATCHING:
            cases[name]["attempts"].append(refusal(exit_code=0, classification="SUCCEEDED"))
        files = {"p/%s.stdout" % probe: lines([{}], "PERSISTENCE ") for probe in M.PROBES}
        files["p/negative.stdout"] = lines([cases], "PERSISTENCE ")
        files.update({"p/collector-%s/output.txt" % name: "READY {}" if r is None else "NOT_READY: " + r
                      for name, r in M.COLLECTOR.items()})
        files.update({"p/summary.json": {"verdict": "PASS", "source_files": {}, "quota_set": {"quota": 1073741824},
                                         "quota_cleared": {"status": "success"}},
                      "p/quiescence-after.json": quiet(), "p/data-before.json": {"refs": {}, "business": {}},
                      "p/data-after.json": {"refs": {}, "business": {}},
                      "p/events.jsonl": [witness(nano(1))] + oneoff(20, "a", "gate") + oneoff(30, "b", "gate")
                      + [witness(nano(40))]})
        return {"persistence": "p"}, files

    def test_persistence(self):
        def case(name, **result):
            def change(files):
                rows = json.loads(files["p/negative.stdout"][len("PERSISTENCE "):])
                rows[name]["attempts"][0]["result"].update(result)
                files["p/negative.stdout"] = lines([rows], "PERSISTENCE ")
            return change
        changes = {"unrelated reason: " + name: case(name, notes=["unrelated"]) for name in M.PERSISTENCE}
        changes.update({
            "unknown classification": case("report_stale", classification="UNKNOWN"),
            "launcher exit 0": case("erofs", launcher_exit=0),
            "collector started after the refusals": lambda f: f["p/events.jsonl"].__setitem__(0, witness(nano(15))),
            "collector stopped before the end": lambda f: f["p/events.jsonl"].pop(),
            "collector gap": lambda f: f["p/events.jsonl"].append(witness(nano(40) + 61*10**9)),
            "extra dispatch": lambda f: f["p/events.jsonl"].extend(oneoff(45, "c", "gate") + [witness(nano(50))]),
            "quota accepted": lambda f: f.update({"p/collector-actual_bucket_quota/output.txt": "READY {}"}),
            "probe missing": lambda f: f.pop("p/erofs.stdout")})
        self.rejects("persistence", self.persistence, changes)

    def readiness(self):
        phases, timeline, files = [], [], {}
        for n, (phase, expect, jobs) in enumerate(M.READINESS):
            phases.append({"phase": phase, "expect": expect, "new_lifecycles": jobs, "run_id": "r1"})
            failed = {"READINESS_FAILED": "check_trino_readiness", "GATE_REJECTED": "verify_silver_publication"}.get(expect)
            timeline.append(snapshot(failed, n+1))
            if expect == "READINESS_FAILED":
                logs = [{"attempt": i, "results": [{"verdict": "FAIL", "error": M.READINESS_ERRORS[phase]}]} for i in range(3)]
            else:
                state, reason = (("COMPLETE", "stale or foreign") if phase == "gate-stale-complete" else ("UNKNOWN", "UNKNOWN"))
                logs = [{"attempt": 1, "results": [{"verdict": "REJECTED", "launcher_exit": 71, "reason": reason,
                                                    "status": {"state": state}}]}]
            files["m/%s-attempt-logs.json" % phase] = logs
        canceled = {"error": "x", "elapsed": 1, "budget": 1, "query_ids": ["q"],
                    "engine_states": {"q": [["FAILED", "USER_CANCELED"]]}}
        data = {"refs": {"silver": "1"}, "business": {"silver": ["row"]}}
        events = [witness(nano(1))]
        for n in range(3):
            events += oneoff(10*(n+1), "g%d" % n, "gate")
        files.update({"m/summary.json": {"verdict": "BLOCKED", "source_files": {},
                                         "reason": "RuntimeError: absolute deadline/cancel not demonstrated"},
                      "m/phases.json": phases, "m/timeline.jsonl": timeline, "m/events.jsonl": events + [witness(nano(50))],
                      "m/pinned-data-2.json": data, "d/data-before.json": data, "c/quiescence-after.json": quiet(),
                      "c/summary.json": {"verdict": "PASS", "source_files": {}, "completes": "m"},
                      "c/deadline-cancel.json": {"deadline_cases": [canceled]*3, "sigterm": {"returncode": 1},
                                                 "unfinished_queries_after": []}})
        return {"publication-trino": "m", "trino-cancel": "c", "publication-states": "d"}, files

    def test_readiness(self):
        def error(phase):
            return lambda f: f["m/%s-attempt-logs.json" % phase][0]["results"][0].update(error="unrelated")
        changes = {"unrelated error: " + phase: error(phase) for phase in M.READINESS_ERRORS}
        changes.update({
            "recovered run failed": lambda f: f["m/timeline.jsonl"][-1].update(state="failed"),
            "recovery lineage stale": lambda f: f["m/timeline.jsonl"][4]["lineage"].update(verdict="STALE"),
            "failure masked": lambda f: f["m/timeline.jsonl"][0]["tasks"]["pipeline_summary"].update(state="success"),
            "phase never finished": lambda f: f["m/timeline.jsonl"].pop(2),
            "gate state lost": lambda f: f["m/gate-catalog-unknown-attempt-logs.json"][0]["results"][0].update(status=None)})
        self.rejects("readiness", self.readiness, changes)


class Selector(unittest.TestCase):
    TEXT = (ROOT/"tests/integration/air02_batch_e2e.sh").read_text()

    def test_gate_r_stays_blocked_and_takes_no_index(self):
        run = subprocess.run(["bash", str(ROOT/"tests/integration/air02_batch_e2e.sh"), "--gate", "real", "--project",
                              PROJECT, "--output", "/nonexistent/out", "--evidence-index", "/nonexistent/index.json"],
                             capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 2)
        self.assertIn("blocked real-serial-runs", self.TEXT)
        self.assertIn('summary["selector"]!="real" and summary["verdict"]=="PASS"', self.TEXT)

    def test_gate_b_pass_needs_the_verifier_for_the_same_selector(self):
        self.assertIn('required.add("gate-b-evidence" if gate_b else "feasibility-evidence")', self.TEXT)
        self.assertIn('verified.get("scope")==scope', self.TEXT)
        self.assertIn("fixtures|recovery|regression) verify_gate_b ;;", self.TEXT)


if __name__ == "__main__":
    unittest.main()
