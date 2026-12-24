"""Read-only Gate B selector verifier (fixtures | recovery | regression).

Recomputes verdicts from hash-pinned raw evidence instead of trusting recorded
PASS labels. It starts nothing. PASS is technical evidence, never acceptance.
"""
import argparse
import datetime
import importlib.util
import json
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("_gate_b_feasibility", ROOT/"tests/integration/air02_feasibility.py")
F = importlib.util.module_from_spec(spec)
spec.loader.exec_module(F)
need = F.need

TASKS = ("validate_parameters", "check_infrastructure", "download_trip_history", "spark_bronze", "spark_silver",
         "verify_silver_publication", "check_trino_readiness", "pipeline_summary")
CORE = "infra/airflow/launcher/citibike_job.py"
FAILURES = {"fail-download65": ("download_trip_history", 0), "fail-bronze67": ("spark_bronze", 1),
            "fail-silver68": ("spark_silver", 2), "summary-failure": ("validate_parameters", 0)}
PARAMETERS = {"out-of-scope-month", "null-month", "array-month", "missing-month", "unknown-key"}
CLEAR_PHASES = ["bronze-only", "silver-only", "gate-suffix", "bronze-suffix"]
READINESS = [("trino-stale-ref", "READINESS_FAILED", 0), ("gate-stale-complete", "GATE_REJECTED", 1),
             ("trino-outage", "READINESS_FAILED", 0), ("trino-unresponsive", "READINESS_FAILED", 0),
             ("trino-recovery", "SUCCESS", 0), ("gate-catalog-unknown", "GATE_REJECTED", 1),
             ("gate-recovery", "SUCCESS", 1)]
STATES = {"no_tables": "EMPTY", "tables_without_snapshot": "UNMARKED", "legacy_commits_without_marks": "UNMARKED",
          "audit_commit_only": "PARTIAL", "first_empty_publication": "COMPLETE",
          "second_run_between_commits": "PARTIAL", "legitimate_empty_publication": "COMPLETE"}
# Every refusal must carry its own reason; a list is one entry per launcher attempt.
FULL, DENIED = "No space left", "Permission denied"
INTENT, LOCK, RECORD = "cannot record launch intent", "cannot open the launch lock", "unconfirmed start"
STALE, REALM, IDENTITY = "stale or in the future", "missing resource realm", "resource identity changed"
INVALID, UNREADABLE = "invalid unconfirmed start record", "cannot read unconfirmed start record"
PERSISTENCE = {
    "intent_enospc": [(INTENT, FULL), (RECORD, INVALID)], "intent_inodes": [(INTENT, FULL)],
    "lock_inodes": [(LOCK, FULL)], "intent_eacces": [(INTENT, DENIED)], "lock_eacces": [(LOCK, DENIED)],
    "lock_unreadable": [(LOCK, DENIED)], "erofs": [(LOCK, "Read-only file system")],
    "intent_corrupt": [(RECORD, UNREADABLE)]*2, "intent_truncated": [(INVALID,)]*2, "intent_oversize": [(INVALID,)]*2,
    "intent_foreign_project": [(INVALID,)]*2, "intent_unreadable": [(UNREADABLE, DENIED)]*2,
    "intent_valid_container_absent": [(RECORD, "recorded in")]*2, "intent_dangling_symlink": [(INTENT, "File exists")],
    "report_stale": [(STALE,)], "report_future": [(STALE,)], "quota_observation_stale": [(STALE,)],
    "domain_observation_stale": [(STALE,)], "mapping_missing": [(REALM,)], "physical_host_missing": [(REALM,)],
    "mapping_unknown_domain": [("unknown backing domain",)], "realm_not_writable": [("not writable",)],
    "virtual_bytes_short": [("insufficient capacity bytes",)], "virtual_inodes_short": [("insufficient capacity inodes",)],
    "quota_unknown": [("MinIO quota/topology proof",)], "quota_limited": [("limited or unknown MinIO bucket quota",)],
    "stage_budget_missing": [("stage peak budget",)], "other_month": [("month mismatch",)],
    "other_project": [(IDENTITY,)], "other_config": [(IDENTITY,)], "other_mounts": [(IDENTITY,)],
    "report_missing": [("report unreadable", "No such file")], "report_unreadable": [("report unreadable", DENIED)],
    "report_corrupt": [("invalid JSON",)]}
DISPATCHING = {"healthy_control": [], "inode_recovery": [(INTENT, FULL)]}
PROBES = ("negative", "intent_enospc", "intent_inodes", "lock_inodes", "erofs", "positive")
COLLECTOR = {"no_desktop_proof": "Desktop requires fresh physical host VHDX proof",
             "stale_physical_proof": STALE, "unmapped_realm": "realm bindings are required",
             "actual_bucket_quota": "MinIO bucket quota", "quota_cleared": None}
READINESS_ERRORS = {"trino-stale-ref": "main ref is stale", "trino-outage": "URLError", "trino-unresponsive": "TimeoutError"}
MAX_EVENT_GAP = 60  # seconds; container health checks emit events every few seconds
TESTS = {"pure": 554, "airflow": 31, "gateb-airflow": 40, "batch": 117, "streaming": 58, "ruff": None, "syntax": None}


def jobs(rows, project, runs, expected, witnesses=True):
    """Complete, exit-coded, non-overlapping one-off lifecycles of exactly these runs."""
    found = {}
    for row in rows:
        attrs = row.get("Actor", {}).get("Attributes", {})
        action = row.get("Action")
        if attrs.get("com.docker.compose.oneoff") != "True" or action not in ("create", "start", "die"):
            continue
        need(attrs.get("com.docker.compose.project") == project
             and attrs.get("org.citibike.airflow.run_id") in runs, "foreign/unbound job event")
        item = found.setdefault(attrs.get("name"), {"attrs": attrs, "events": {}})
        need(action not in item["events"], "duplicate lifecycle event")
        item["events"][action] = row["timeNano"]
        if action == "die":
            item["exit_code"] = attrs.get("exitCode")
    need(len(found) == expected, "missing/unexpected lifecycle: %d != %d" % (len(found), expected))
    for item in found.values():
        times = item["events"]
        need(set(times) == {"create", "start", "die"} and times["create"] <= times["start"] < times["die"],
             "partial/invalid lifecycle")
    spans = sorted((r["events"]["create"], r["events"]["die"]) for r in found.values())
    need(all(a[1] <= b[0] for a, b in zip(spans, spans[1:])), "overlapping job lifecycles")
    if witnesses:
        seen = [r.get("timeNano", 0) for r in rows if str(r.get("Action", "")).startswith("exec_die")]
        need(seen and (not spans or (min(seen) < spans[0][0] and max(seen) > spans[-1][1])),
             "event collector does not cover every lifecycle")
    return found


def covered(rows, attempts):
    """The live collector must span every attempt, or the absence of a dispatch proves nothing."""
    times = [r.get("timeNano", 0) for r in rows]
    witnesses = [r.get("timeNano", 0) for r in rows if str(r.get("Action", "")).startswith("exec_die")]
    need(attempts and witnesses, "no attempts or no event witness")
    begin = min(F.stamp(a["started_at"]).timestamp() for a in attempts)
    end = max(F.stamp(a["ended_at"]).timestamp() for a in attempts)
    # Launcher stamps have whole seconds: the attempt may have ended up to a second after ended_at.
    need(min(witnesses)/1e9 < begin and max(witnesses)/1e9 > end+1, "event collector does not cover every attempt")
    need(all(0 <= b-a <= MAX_EVENT_GAP*10**9 for a, b in zip(times, times[1:])), "event collector gap")


def refused(attempt, reasons):
    result = attempt["result"]
    text = " | ".join(map(str, result.get("notes", []))) + str(result.get("pending_start") or "")
    # `reconcile` reports the unresolved start itself and has no job classification.
    blocked = result.get("classification") == "BLOCKED" or (result["job"] == "reconcile" and result["pending_start"])
    need(attempt["exit"] == result["launcher_exit"] == 65 and blocked, "attempt was not BLOCKED")
    need(all(reason in text for reason in reasons), "refused for another reason: " + text[:200])


def succeeded(snap):
    need(snap["state"] == "success" and snap["lineage"]["verdict"] == "PASS" and set(snap["tasks"]) == set(TASKS)
         and all(t["state"] == "success" for t in snap["tasks"].values()), "run is not fully successful")


def outcomes(rows):
    """Distinct finished snapshots in order: one per clear/retry phase."""
    found = []
    for row in rows:
        if (row["state"] in ("success", "failed")
                and all(t["state"] in ("success", "failed", "upstream_failed") for t in row["tasks"].values())):
            key = (row["run_id"], row["state"], {n: (t["state"], t["try_number"]) for n, t in row["tasks"].items()})
            if not found or found[-1][0] != key:
                found.append((key, row))
    return [row for _, row in found]


def blocked_downstream(tasks, failed):
    need(set(tasks) == set(TASKS), "all eight task states required")
    position = TASKS.index(failed)
    for number, name in enumerate(TASKS):
        want = ("failed" if name in (failed, "pipeline_summary") else
                "success" if number < position else "upstream_failed")
        need(tasks[name]["state"] == want, "%s is %s, not %s" % (name, tasks[name]["state"], want))


def quiet(value):
    need(value.get("paused") is True and value.get("active_runs") == 0 and value.get("pending_present") is False
         and all(value.get(k, ["UNKNOWN"]) == [] for k in ("active_oneoffs", "batch_apps", "unsafe_unpaused_dags"))
         and value.get("metadata"), "quiescence missing or unknown")
    for row in value["metadata"].values():
        need(row["run_state"] in ("success", "failed") and row["nonterminal_tis"] == []
             and row["other_active_runs"] == [], "nonterminal metadata")
    need(all(p["owned_processes"] == [] and p["unknown_task_pids"] == [] and p["unknown_process_visibility"] == []
             for p in value["processes"]), "process quiescence unknown")


class Evidence:
    def __init__(self, store, root, project):
        self.s, self.root, self.project = store, root, project

    def bind(self, mapping):
        """Current bytes, except test-only helper variants archived and pinned by the index."""
        need(type(mapping) is dict and CORE in mapping, "incomplete source binding")
        for name, expected in mapping.items():
            path = self.root/name
            need(".." not in Path(name).parts and not Path(name).is_absolute(), "invalid source path")
            if path.is_file() and F.file_sha(path) == expected:
                continue
            archived = self.s.index.get("source_variants", {}).get(name, {}).get(expected)
            need(re.fullmatch(r"tests/integration/air02_gateb_[a-z_]+\.py", name) and archived
                 and self.s.pins.get(archived) == expected, "source drift: " + name)

    def case(self, name, final="final-current-quiescence.json"):
        base = self.s.index["cases"][name]
        summary = self.s.json(base+"/summary.json")
        need(summary["verdict"] == "PASS" and "cleanup_error" not in summary and "restore_error" not in summary,
             name + " did not complete")
        self.bind(summary["source_files"])
        quiet(self.s.json(base+"/"+final))
        return base, summary

    def events(self, base, runs, expected):
        return jobs(self.s.events(base+"/events.jsonl"), self.project, set(runs), expected)

    def lines(self, name, prefix):
        return [F.parse(x[len(prefix):]) for x in self.s.read(name).decode("utf-8").splitlines() if x.startswith(prefix)]

    def data(self, base):
        """Every pinned-data observation of a run in order, from raw command output (the parsed copy is overwritten)."""
        names = sorted(n for n in self.s.pins if re.fullmatch(re.escape(base)+r"/command-[0-9]{4}\.stdout", n))
        return [row for n in names for row in self.lines(n, "GATEB_DATA ")]

    def latest(self, base, summary):
        need(len(summary["runs"]) == 1, "one run required: " + base)
        return self.s.json("%s/%s-latest.json" % (base, summary["runs"][0]))

    def first_run(self):
        # This attempt stopped later at its own data query, so it keeps its BLOCKED label; the DagRun itself finished.
        base = self.s.index["cases"]["first-run"]
        summary = self.s.json(base+"/summary.json")
        need(summary["verdict"] == "BLOCKED", "first-run attempt differs")
        self.bind(summary["source_files"])
        snap = self.latest(base, summary)
        succeeded(snap)
        need(snap["tasks"]["check_infrastructure"]["result"]["result"]["bronze_domain"]["verdict"] == "ABSENT_ALLOWED",
             "first run did not start from absent tables")
        found = self.events(base, summary["runs"], 4)
        need(all(j["exit_code"] == "0" for j in found.values()), "job did not exit 0")
        return {"bronze_domain": "ABSENT_ALLOWED", "lifecycles": 4, "attempt_label": "BLOCKED"}

    def happy(self):
        base, summary = self.case("happy")
        need(len(set(summary["runs"])) == 3, "three continuous runs required")
        found = self.events(base, summary["runs"], 12)
        need(all(j["exit_code"] == "0" for j in found.values()), "job did not exit 0")
        for run in summary["runs"]:
            snap = self.s.json("%s/%s-latest.json" % (base, run))
            succeeded(snap)
        before, after = (self.s.json(base+"/pinned-data-%d.json" % n) for n in (1, 2))
        need(before["business"] == after["business"] and before["schemas"] == after["schemas"]
             and before["month_counts"] == after["month_counts"] == {"2026-03": 10, "2026-10": 7}
             and all(before["refs"][k] != after["refs"][k] for k in after["refs"]), "replay is not data-identical")
        return {"runs": 3, "tasks": 24, "lifecycles": 12, "business_differences": 0}

    def parameters(self):
        base, summary = self.case("parameters")
        rows = self.s.json(base+"/parameter-results.json")
        need({r["case"] for r in rows} == PARAMETERS and all(r["verdict"] == "PASS" for r in rows)
             and all((r["returncode"] != 0 and r["dagrun_created"] is False) or r["case"] == "unknown-key"
                     for r in rows), "parameter control missing")
        snap = self.latest(base, summary)
        need(snap["state"] == "failed", "unknown key was not refused")
        blocked_downstream(snap["tasks"], "validate_parameters")
        self.events(base, summary["runs"], 0)
        return {"cases": 5, "jobs": 0}

    def stage_failures(self):
        for name, (task, count) in FAILURES.items():
            base, summary = self.case(name)
            need(summary["expected_failed_task"] == task, "fault case differs")
            self.events(base, summary["runs"], count)
            snap = self.latest(base, summary)
            need(snap["state"] == "failed", "failure was masked")
            blocked_downstream(snap["tasks"], task)
        return {name: "PASS" for name in FAILURES}

    def same_run_clear(self):
        base, summary = self.case("same-run-clear")
        need(summary["completed_phases"] == CLEAR_PHASES, "clear/retry phase missing")
        succeeded(self.latest(base, summary))
        self.events(base, summary["runs"], 6)
        before, after = (self.s.json(base+"/%s-pinned-data.json" % n) for n in ("baseline", "final"))
        need(before["business"] == after["business"], "retry changed business data")
        return {"phases": 4, "lifecycles": 6}

    def partial(self):
        base, summary = self.case("partial")
        diagnostic = self.s.json(base+"/actual-partial-diagnostic.json")
        need(diagnostic["result"]["status"]["state"] == "PARTIAL" and diagnostic["result"]["exit_code"] == 1
             and diagnostic["publication_predicate_passed"] is False, "actual PARTIAL refusal missing")
        succeeded(self.latest(base, summary))
        self.events(base, summary["runs"] + [diagnostic["context"]["run_id"]], 6)
        before, after = (self.s.json(base+"/%s-pinned-data.json" % n) for n in ("baseline", "final"))
        need(before["business"] == after["business"], "recovery changed business data")
        return {"state": "PARTIAL", "lifecycles": 6}

    def readiness(self):
        # The scheduler phases completed; that run then stopped at its own cancel oracle, so it keeps
        # its BLOCKED label and the cancel evidence comes from the separate completion probe.
        base = self.s.index["cases"]["publication-trino"]
        summary = self.s.json(base+"/summary.json")
        need(summary["verdict"] == "BLOCKED" and not {"cleanup_error", "restore_error"} & set(summary)
             and summary["reason"] == "RuntimeError: absolute deadline/cancel not demonstrated", "matrix ended elsewhere")
        self.bind(summary["source_files"])
        probe, completion = self.case("trino-cancel", "quiescence-after.json")
        need(completion["completes"] == Path(base).name, "completion probe belongs to another matrix")
        phases = self.s.json(base+"/phases.json")
        need([(p["phase"], p["expect"], p["new_lifecycles"]) for p in phases] == READINESS, "readiness phase missing")
        self.events(base, {p["run_id"] for p in phases}, 3)
        finished = outcomes(self.s.events(base+"/timeline.jsonl"))
        need([r["run_id"] for r in finished] == [p["run_id"] for p in phases], "timeline differs from the phases")
        for p, snap in zip(phases, finished):
            if p["expect"] == "SUCCESS":
                succeeded(snap)
            else:
                need(snap["state"] == "failed", "failure was masked")
                blocked_downstream(snap["tasks"], "check_trino_readiness" if p["expect"] == "READINESS_FAILED"
                                   else "verify_silver_publication")
            if p["expect"] == "READINESS_FAILED":
                logs = self.s.json("%s/%s-attempt-logs.json" % (base, p["phase"]))
                need(len(logs) == 3 and all(len(a["results"]) == 1 and a["results"][0]["verdict"] == "FAIL"
                                            for a in logs), "three explicit bounded failures required")
                need(len({a["attempt"] for a in logs}) == 3
                     and all(READINESS_ERRORS[p["phase"]] in a["results"][0]["error"] for a in logs), "wrong failure reason")
            if p["expect"] == "GATE_REJECTED":
                result = self.s.json("%s/%s-attempt-logs.json" % (base, p["phase"]))[0]["results"][0]
                state = (result.get("status") or {}).get("state")
                need(result["verdict"] == "REJECTED" and result["launcher_exit"] == 71
                     and (state == "COMPLETE" and "stale or foreign" in result["reason"]
                          if p["phase"] == "gate-stale-complete" else state == "UNKNOWN" and "UNKNOWN" in result["reason"]),
                     "gate rejection differs")
        cancel = self.s.json(probe+"/deadline-cancel.json")
        late = [c for c in cancel["deadline_cases"] if c["error"]]
        done, canceled = [["FINISHED", None]], [["FAILED", "USER_CANCELED"]]
        need(all(c["elapsed"] <= c["budget"]+1.5 for c in late)
             and all(v in (done, canceled) for c in cancel["deadline_cases"] for v in c["engine_states"].values())
             and sum(c["engine_states"][c["query_ids"][-1]] == canceled for c in late if c["query_ids"]) >= 3
             and cancel["sigterm"]["returncode"] == 1 and cancel["unfinished_queries_after"] == [],
             "deadline/SIGTERM cancellation missing")
        start = self.s.json(base+"/pinned-data-2.json")
        end = self.s.json(self.s.index["cases"]["publication-states"]+"/data-before.json")
        need(start["refs"] == end["refs"] and start["business"] == end["business"], "read-only matrix changed data")
        return {"phases": len(phases), "lifecycles": 3}

    def states(self):
        base, summary = self.case("publication-states", "quiescence-after.json")
        rows = {r["case"]: r for r in summary["states"]["rows"]}
        need({k: r["status"]["state"] for k, r in rows.items()} == STATES
             and all(r["exit_code"] == (0 if r["status"]["state"] == "COMPLETE" else 1) for r in rows.values())
             and not any(summary["states"]["counts"].values()), "publication state control differs")
        value = self.s.json(base+"/predicate.json")
        need({k for k, r in value["gate"].items() if r[0]} == {k for k, v in STATES.items() if v == "COMPLETE"}
             and set(value["gate"]) == set(STATES) | {"foreign_complete"}, "gate verdict differs")
        ready = value["readiness"]
        need({k for k, r in ready.items() if r["verdict"] == "PASS"} == {"empty_complete"}
             and {"previous_publication", "nonexistent_snapshot", "missing_table"} <= set(ready), "readiness differs")
        before, after = (self.s.json(base+"/data-%s.json" % n) for n in ("before", "after"))
        need(before["refs"] == after["refs"] and before["business"] == after["business"], "business tables changed")
        return {"states": sorted(set(STATES.values())), "empty_complete": "PASS",
                "scope": "real Iceberg/Trino harness, not a DagRun"}

    def persistence(self):
        base, summary = self.case("persistence", "quiescence-after.json")
        cases = {}
        for probe in PROBES:
            rows = self.lines("%s/%s.stdout" % (base, probe), "PERSISTENCE ")
            need(len(rows) == 1 and not set(rows[0]) & set(cases), "one raw result per probe required")
            cases.update(rows[0])
        need(set(cases) == set(PERSISTENCE) | set(DISPATCHING), "persistence/resource control missing")
        runs, stamped = [], []
        for name, reasons in {**PERSISTENCE, **DISPATCHING}.items():
            attempts = list(cases[name]["attempts"])
            stamped += [a["result"] for a in attempts if a["result"]["job"] != "reconcile"]
            if name in DISPATCHING:
                last = attempts.pop()
                need(last["exit"] == 0 and last["result"]["classification"] == "SUCCEEDED", name + " did not recover")
                runs.append(last["run_id"])
            need(len(attempts) == len(reasons), name + " has another number of attempts")
            for attempt, reason in zip(attempts, reasons):
                refused(attempt, reason)
        rows = self.s.events(base+"/events.jsonl")
        covered(rows, stamped)
        jobs(rows, self.project, set(runs), len(DISPATCHING))
        for name, reason in COLLECTOR.items():
            text = self.s.read("%s/collector-%s/output.txt" % (base, name)).decode("utf-8")
            need(text.startswith("READY ") if reason is None else text.startswith("NOT_READY") and reason in text,
                 "collector control differs: " + name)
        need(summary["quota_set"]["quota"] == 1073741824 and summary["quota_cleared"].get("status") == "success",
             "bucket quota was not set and cleared")
        before, after = (self.s.json(base+"/data-%s.json" % n) for n in ("before", "after"))
        need(before["refs"] == after["refs"] and before["business"] == after["business"], "published data changed")
        return {"fail_closed": len(PERSISTENCE), "dispatching_controls": len(DISPATCHING), "collector": len(COLLECTOR)}

    def stale_writer(self):
        base, summary = self.case("stale-writer")
        plan = list(self.s.json(base+"/authority.json")["runs"])
        need(len(plan) == 1, "one authorized run required")
        logs = self.s.json(base+"/stale-attempt-log.json")
        need(len(logs) == 1 and len(logs[0]["results"]) == 1, "one refused Silver attempt required")
        result = logs[0]["results"][0]
        refused({"exit": result["launcher_exit"], "result": result}, ("resource admission unavailable", STALE))
        need(result["service"] == "spark-batch-silver" and result["exit_code"] is None, "refused attempt ran a job")
        failed, final = outcomes(self.s.events(base+"/timeline.jsonl"))
        need(failed["state"] == "failed" and failed["tasks"]["spark_silver"]["try_number"] == logs[0]["attempt"]
             and {failed["run_id"], final["run_id"]} == set(plan), "outcome belongs to another attempt")
        blocked_downstream(failed["tasks"], "spark_silver")
        succeeded(final)
        rows = self.s.events(base+"/events.jsonl")
        covered(rows, [result])
        found = jobs(rows, self.project, set(plan), 2)
        need(all(j["exit_code"] == "0" for j in found.values())
             and {j["attrs"].get("org.citibike.airflow.task_id") for j in found.values()}
             == {"spark_silver", "verify_silver_publication"}
             and min(j["events"]["create"] for j in found.values())/1e9 > F.stamp(result["ended_at"]).timestamp(),
             "a job was dispatched before the fresh report")
        before, refusal, after = self.data(base)
        need(before["business"] and before["refs"] == refusal["refs"]
             and before["business"] == refusal["business"] == after["business"] and before["schemas"] == after["schemas"]
             and before["refs"]["bronze"] == after["refs"]["bronze"]
             and before["refs"]["silver"] != after["refs"]["silver"], "refusal or recovery changed business data")
        return {"refused": 1, "recovered": 1}

    def gate_a(self, names):
        """Accepted Gate A raw evidence, recomputed against current source and image bytes."""
        pin = self.s.index["gate_a"]
        path = Path(pin["path"])
        need(path.is_file() and F.file_sha(path) == pin["sha256"], "accepted Gate A index differs")
        store = F.Store(path)
        old, project = store.index["runtime_identity"], store.index["project"]
        current = self.s.index["runtime_identity"]
        need({k: v["id"] for k, v in old["images"].items()} == {k: v["id"] for k, v in current["images"].items()},
             "Gate A immutable images differ from the current candidate")
        # Only this selector script changed after Gate A; every other accepted byte must still be current.
        accepted, now = store.index["candidate_source_files"], F.candidate_manifest(self.root)
        changed = {name for name, sha in accepted.items() if now.get(name) != sha}
        need(changed <= {"tests/integration/air02_batch_e2e.sh"}, "source drift since Gate A: " + ", ".join(sorted(changed)))
        fixture, home = F.fixture_module(self.root), Path(pin["source_root"])
        run = {"admission": lambda: F.verify_admission(store, self.root, old, project),
               "demand": lambda: F.verify_demands(store, self.root, old, project),
               "cleanup": lambda: F.verify_cleanup(store, self.root, project, fixture),
               "timing": lambda: F.verify_timing(store, home, old),
               "legacy": lambda: F.verify_regression(store, self.root)}
        return {name: run[name]() for name in names}

    def tests(self):
        records = self.s.index["tests"]
        need(set(records) == set(TESTS), "mandatory suite missing")
        images, result = self.s.index["runtime_identity"]["images"], {}
        for name, minimum in TESTS.items():
            meta = self.s.json(records[name]["metadata"])
            need(meta["returncode"] == 0 and meta["candidate_source_files"] == F.candidate_manifest(self.root),
                 "suite failed or ran on other bytes: " + name)
            service = {"airflow": "airflow-scheduler", "gateb-airflow": "airflow-scheduler", "batch": "spark-worker",
                       "streaming": "spark-worker"}.get(name, "trip-downloader")
            need(meta["image_id"] == images[service]["id"], "suite image differs: " + name)
            text = self.s.read(records[name]["output"]).decode("utf-8")
            if minimum is None:
                need({"ruff": "All checks passed!", "syntax": "AIR02_SYNTAX_PASS"}[name] in text, name + " missing")
                result[name] = "PASS"
                continue
            passed = re.findall(r"^=+ ([0-9]+) passed(?:, [0-9]+ warnings?)? in ", text, re.M)
            count = int(passed[-1]) if passed else F.unittest_count(text)
            need(count >= minimum, "%s ran %d tests, expected at least %d" % (name, count, minimum))
            result[name] = count
        return result


def observe():
    """Read-only, inside the owned scheduler: every DagRun/TI, process, one-off, Spark app and start intent."""
    from airflow.models import DagRun, TaskInstance
    from airflow.utils.session import create_session
    fixture = F.fixture_module(ROOT)
    sys.path.insert(0, str(ROOT/"infra/airflow/launcher"))
    import citibike_job as launcher
    cfg = launcher.load_config(dict(os.environ))
    value = fixture.G.inside("idle", None)
    value.update(metadata={}, processes=[])
    with create_session() as session:
        runs = session.query(DagRun).all()
        for run in runs:
            need(run.dag_id == fixture.G.DAG, "unexpected DAG run in the owned metadata")
            tis = session.query(TaskInstance).filter_by(dag_id=run.dag_id, run_id=run.run_id).all()
            row = fixture.metadata_snapshot(run, tis)
            row["other_active_runs"] = [r.run_id for r in runs if r.state in ("queued", "running") and r.run_id != run.run_id]
            need(fixture.metadata_stopped(row), "nonterminal metadata: " + run.run_id)
            value["metadata"][run.run_id] = row
            value["processes"].append(fixture.owned_processes(run.run_id, [ti.pid for ti in tis if ti.pid]))
    docker, reader = launcher._air02_execution(launcher.Docker(timeout=cfg.docker_timeout))
    value.update(active_oneoffs=[c["Id"] for c in docker.oneoff_containers(cfg.project)
                                 if launcher._running(c) or launcher._starting(c)],
                 pending_present=launcher.StartIntent(cfg).read() is not None,
                 batch_apps=launcher.batch_apps(reader(cfg.spark_master_url)))
    quiet(value)
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    print("AIR02_RUNTIME_STATE " + json.dumps({"contract_version": 1, "observed_at": now, "observation": value}))
    return 0


def verify(gate, index_path, runtime, live, root=ROOT):
    store = F.Store(index_path)
    index, project = store.index, store.index.get("project", "")
    need(index.get("contract_version") == 1 and index.get("purpose") == "AIR02_GATE_B"
         and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest", project), "owned Gate B evidence index required")
    need(index.get("candidate_source_files") == F.candidate_manifest(root), "final candidate manifest drift")
    need(index["runtime_identity"] == runtime and runtime["project"] == project, "live runtime identity differs")
    need(type(live) is dict and live.get("contract_version") == 1, "live quiescence observation required")
    age = (datetime.datetime.now(datetime.timezone.utc)-F.stamp(live["observed_at"])).total_seconds()
    need(-5 <= age <= 120, "live quiescence observation is stale")
    quiet(live["observation"])
    store.verify_all()
    e = Evidence(store, root, project)
    checks = {
        "fixtures": lambda: {"first_run": e.first_run(), "happy_replay": e.happy(),
                             "parameters": e.parameters(), "stage_failures": e.stage_failures(),
                             "same_run_clear": e.same_run_clear(), "partial_publication": e.partial(),
                             "publication_trino": e.readiness(), "publication_states": e.states()},
        "recovery": lambda: {"persistence_and_admission": e.persistence(), "stale_between_writers": e.stale_writer(),
                             "gate_a": e.gate_a(("admission", "demand", "cleanup", "timing"))},
        "regression": lambda: {"suites": e.tests(), "air01": e.gate_a(("legacy",))},
    }[gate]()
    need(F.file_sha(index_path) == store.index_sha256, "index changed during verification")
    return {"contract_version": 1, "verdict": "PASS", "scope": "GATE_B_" + gate.upper(), "project": project,
            "checks": checks, "artifact_count": len(store.pins), "evidence_index_sha256": store.index_sha256,
            "acceptance_ready": False, "review_required": "final independent review and Owner acceptance"}


def main():
    if sys.argv[1:] == ["--observe"]:
        return observe()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gate", choices=("fixtures", "recovery", "regression"), required=True)
    for name in ("evidence-index", "runtime-identity", "runtime-state", "output"):
        parser.add_argument("--"+name, type=Path, required=True)
    args = parser.parse_args()
    need(not args.output.exists(), "fresh verifier output required")
    result, code = {"contract_version": 1, "verdict": "BLOCKED", "acceptance_ready": False}, 3
    try:
        values = []
        for path, prefix in ((args.runtime_identity, "AIR02_RUNTIME_IDENTITY "), (args.runtime_state, "AIR02_RUNTIME_STATE ")):
            rows = [line[len(prefix):] for line in path.read_text().splitlines() if line.startswith(prefix)]
            need(len(rows) == 1, "one actual observation required: " + prefix.strip())
            values.append(F.parse(rows[0]))
        result, code = verify(args.gate, args.evidence_index, *values), 0
    except Exception as exc:
        result["reason"] = type(exc).__name__ + ": " + str(exc)
    args.output.write_text(json.dumps(result, sort_keys=True, indent=2) + "\n")
    print("AIR02_GATE_B_RESULT " + json.dumps(result, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
