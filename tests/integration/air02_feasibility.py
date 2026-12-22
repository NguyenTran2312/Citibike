"""Read-only Gate A evidence verifier. PASS is technical, never deployment authority."""
import argparse
import datetime
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
MAX_FILE = 64 * 1024 * 1024
REQUIRED_TESTS = {"pure", "airflow", "p2-focused", "ruff", "syntax"}
DEMAND_CASES = {"physical-bytes-demand", "virtual-bytes-demand", "virtual-inodes-demand"}
TIMING_CASES = {"inner-deadline", "execution-timeout", "mark-failed", "spark-cancel",
                "clear-running", "scheduler-kill-recreate", "n2-reap", "n3-block"}


def need(value, message):
    if not value:
        raise ValueError(message)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def file_sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pairs(items):
    result = {}
    for key, value in items:
        need(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def parse(raw):
    return json.loads(raw, object_pairs_hook=pairs,
                      parse_constant=lambda value: (_ for _ in ()).throw(ValueError("nonfinite JSON")))


def stamp(value):
    need(isinstance(value, str), "timestamp missing")
    result = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    need(result.tzinfo is not None, "timestamp lacks timezone")
    return result


def candidate_manifest(root):
    files = set()
    for name in ("infra/airflow", "batch", "ingestion", "streaming", "tests/unit",
                 "tests/airflow", "tests/batch", "tests/streaming", "tests/integration"):
        files.update(p for p in (root/name).rglob("*")
                     if p.is_file() and p.suffix in (".py", ".yml", ".sh", ".ps1"))
    for name in ("docker-compose.yml", ".github/workflows/air02.yml"):
        if (root/name).is_file():
            files.add(root/name)
    need(files and all(not p.is_symlink() for p in files), "source manifest missing or symlinked")
    return {str(p.relative_to(root)): file_sha(p) for p in sorted(files)}


class Store:
    """Pinned local evidence only; index data never supplies code or commands."""
    def __init__(self, path):
        self.base = path.resolve().parent
        need(path.is_file() and path.stat().st_size <= 1048576, "bounded evidence index required")
        raw = path.read_bytes()
        self.index_sha256 = hashlib.sha256(raw).hexdigest()
        self.index = parse(raw)
        self.pins = self.index.get("artifacts")
        need(type(self.pins) is dict and self.pins, "pinned artifact inventory required")
        self.cache = {}

    def read(self, name):
        need(type(name) is str and name in self.pins, "unbound/missing artifact: " + str(name))
        rel = Path(name)
        need(not rel.is_absolute() and ".." not in rel.parts and "\\" not in name,
             "artifact must be a relative path below index directory")
        path = (self.base/rel).resolve()
        need(self.base in path.parents and path.is_file(), "artifact escaped/missing: " + name)
        expected = self.pins[name]
        need(type(expected) is str and re.fullmatch(r"[0-9a-f]{64}", expected), "invalid artifact digest")
        if name not in self.cache:
            need(path.stat().st_size <= MAX_FILE, "artifact exceeds read bound")
            raw = path.read_bytes()
            need(hashlib.sha256(raw).hexdigest() == expected, "artifact hash mismatch: " + name)
            self.cache[name] = raw
        return self.cache[name]

    def json(self, name):
        return parse(self.read(name))

    def events(self, name):
        raw = self.read(name)
        need(raw and raw.endswith(b"\n"), "missing/truncated event collector")
        rows = [parse(line) for line in raw.splitlines()]
        need(rows and all(type(row) is dict for row in rows), "invalid events")
        return rows

    def verify_all(self):
        need(len(self.pins) <= 10000, "artifact inventory exceeds bound")
        total = 0
        for name in self.pins:
            total += len(self.read(name))
            need(total <= 512 * 1024 * 1024, "evidence package exceeds total read bound")


def source_binding(mapping, root, required=()):
    need(type(mapping) is dict and mapping and set(required) <= set(mapping), "incomplete source binding")
    for name, expected in mapping.items():
        rel = Path(name)
        need(not rel.is_absolute() and ".." not in rel.parts, "invalid source path")
        path = root/rel
        need(path.is_file() and file_sha(path) == expected, "source drift: " + name)


def full_quiescence(value):
    need(all(value.get(key, ["UNKNOWN"]) == [] for key in
             ("unpaused", "active_runs", "nonterminal_tis", "containers", "batch_apps"))
         and "intent" in value and value["intent"] is None, "full metadata/Docker/Spark/intent quiescence missing")
    processes = value.get("processes", {})
    need(processes.get("processes") == [] and processes.get("unknown") == [], "process quiescence unknown")


def lifecycle(store, path, project, run, expected_count, zero=False):
    rows = store.events(path)
    jobs = {}
    for row in rows:
        attrs = row.get("Actor", {}).get("Attributes", {})
        if row.get("Action") in ("create", "start") and zero:
            raise ValueError("unexpected container dispatch in negative control")
        if attrs.get("com.docker.compose.oneoff") != "True":
            continue
        need(attrs.get("com.docker.compose.project") == project
             and attrs.get("org.citibike.airflow.run_id") == run, "foreign/unbound job event")
        action = row.get("Action")
        if action not in ("create", "start", "die"):
            continue
        name = attrs.get("name")
        item = jobs.setdefault(name, {"attrs": attrs, "events": {}})
        need(action not in item["events"], "duplicate lifecycle event")
        item["events"][action] = row["timeNano"]
        if action == "die":
            item["exit_code"] = attrs.get("exitCode")
    need(len(jobs) == expected_count, "missing/unexpected lifecycle")
    for item in jobs.values():
        times = item["events"]
        need(set(times) == {"create", "start", "die"}
             and times["create"] <= times["start"] < times["die"], "partial/invalid lifecycle")
    spans = sorted((r["events"]["start"], r["events"]["die"]) for r in jobs.values())
    need(all(a[1] <= b[0] for a, b in zip(spans, spans[1:])), "overlapping job lifecycles")
    starts = [r["events"]["create"] for r in jobs.values()]
    ends = [r["events"]["die"] for r in jobs.values()]
    witnesses = [r.get("timeNano", 0) for r in rows if r.get("Action", "").startswith("exec_die")]
    need(witnesses and (not starts or min(witnesses) < min(starts))
         and (not ends or max(witnesses) > max(ends)), "missing ordered live event witnesses")
    return jobs, rows


def fixture_module(root):
    path = root/"tests/integration/air02_targeted_fixture.py"
    spec = importlib.util.spec_from_file_location("_gate_a_fixed_fixture", path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


def fresh_proof(proof, report, stage):
    need(proof.get("verdict") == "PASS" and proof.get("stage") == stage
         and proof.get("report_id") == report["report_id"]
         and proof.get("report_sha256") == digest(report), "admission/report mismatch")
    dates = [report["observed_at"]] + [d["quota_observed_at"] for d in report["domains"].values()
                                      if "quota_observed_at" in d]
    need(all(-5 <= (stamp(proof["checked_at"])-stamp(t)).total_seconds() <= 300 for t in dates),
         "admission was stale/future at its actual check")


def verify_chain(s, root, identity, project, f):
    base = s.index["chain"]
    ready = s.json(base+"/ready.json")
    scope = s.json(base+"/fixture-scope.json")
    need(scope["source_files"] == f.manifest() and ready["source_files"] == f.manifest(),
         "eight-task harness/source manifest differs from final candidate")
    need(scope["project"] == project and scope["launcher_identity"]["identity"] == identity,
         "chain deployment identity differs")
    need(hashlib.sha256(s.read(base+"/fixture-scope.json")).hexdigest() == ready["scope_sha256"],
         "scope digest differs")
    final = s.json(base+"/actual-eight-task/final.json")
    snap = final["snapshot"]
    need(snap["run_id"] == scope["run"]["run_id"] and snap["state"] == "success"
         and set(snap["tasks"]) == set(f.G.TASKS)
         and all(row["state"] == "success" for row in snap["tasks"].values()), "eight tasks not successful")
    jobs, rows = lifecycle(s, base+"/actual-eight-task/events.jsonl", project, snap["run_id"], 4)
    need(all(job["exit_code"] == "0" for job in jobs.values()), "job lifecycle did not exit0")
    f.G.validate_dispatch(jobs, [snap])
    before = s.json(base+"/actual-eight-task/identity.json")["baseline"]
    f.verify_roundtrip(snap, before, final["publication"])
    need(snap["lineage"]["verdict"] == "PASS"
         and snap["tasks"]["pipeline_summary"]["result"]["result"]["verdict"] == "PASS", "lineage/summary missing")
    reports = {}
    for name in s.index["chain_reports"]:
        need(name.startswith(base+"/actual-eight-task/refresh-"), "unbound chain report")
        value = s.json(name)
        prefix = str(Path(name).parent)
        physical_raw = s.read(prefix+"/desktop-proof.json")
        physical = parse(physical_raw)
        inventory = s.json(prefix+"/inventory.json")
        need(value["domains"]["windows_physical"]["desktop_proof_sha256"] == digest(physical)
             and value["evidence"]["desktop_proof_file"]["file_sha256"] == hashlib.sha256(physical_raw).hexdigest()
             and value["evidence"]["inventory_sha256"] == digest(inventory),
             "actual physical proof/inventory provenance differs")
        need(value["identity"] == identity, "resource report identity differs")
        reports[(value["report_id"], digest(value))] = value
    for name in f.G.TASKS[2:6]:
        proof = snap["tasks"][name]["result"]["admission"]
        report = reports[(proof["report_id"], proof["report_sha256"])]
        fresh_proof(proof, report, name)
    full_quiescence(s.json(base+"/final-quiescence.json"))
    sampled = s.json(base+"/resource-smoke/summary.json")
    observations = [parse(line) for line in s.read(base+"/resource-smoke/observations.jsonl").splitlines()]
    valid = [row for row in observations if "observation_error" not in row]
    need(sampled["samples"] == len(observations) and sampled["good_samples"] == len(valid)
         and sampled["error_samples"] == len(observations)-len(valid) and valid,
         "resource sample accounting mismatch")
    need(sampled["worker_helper_completion_unknown"] is False
         and all(row["docker_vm_worker_memory"]["status"] == "OBSERVED"
                 and row["docker_vm_worker_memory"]["completion_confirmed"]
                 and not any(state["oom_killed"] for state in row["states"]) for row in valid),
         "resource UNKNOWN helper or observed OOM")
    required_services = {"airflow-scheduler", "airflow-webserver", "trino", "iceberg-rest", "spark-worker",
                         "airflow-db", "spark-master", "minio", "trip-fixture"}
    need(all(required_services <= {state["service"] for state in row["states"]} for row in valid),
         "co-resident fixture service missing from valid samples")
    total = s.json(base+"/final-source-runtime-scope.json")["docker_vm_total_bytes"]
    need(all(row["docker_vm_worker_memory"]["meminfo_kib"]["MemTotal"]*1024 == total for row in valid),
         "VM memory does not reconcile Docker capacity")
    coverage = {}
    for job in jobs.values():
        task = job["attrs"]["org.citibike.airflow.task_id"]
        coverage[task] = sum(job["events"]["start"] <= stamp(row["docker_vm_worker_memory"]["started_utc"]).timestamp()*1e9
                             <= stamp(row["docker_vm_worker_memory"]["ended_utc"]).timestamp()*1e9 <= job["events"]["die"]
                             for row in valid)
    need(all(coverage.get(task, 0) > 0 for task in ("spark_bronze", "spark_silver")), "heavy Spark stage not resource sampled")
    minimum = min(row["docker_vm_worker_memory"]["meminfo_kib"]["MemAvailable"] for row in valid)
    need(minimum > 0, "no positive measured VM headroom")
    return {"tasks": 8, "events": len(rows), "lifecycles": 4, "stage_vm_samples": coverage,
            "resource_samples": len(observations), "valid_samples": len(valid),
            "sampling_gaps": [{"utc": row["utc"], "ended_utc": row["ended_utc"], "error": row["observation_error"]}
                              for row in observations if "observation_error" in row],
            "sampled_min_available_gib": minimum/1048576,
            "limits": ["sampled fixture smoke only; not continuous peaks or real-data capacity",
                       "all resource errors and unsampled short stages retained"]}


def verify_admission(s, root, identity, project):
    cases = s.index["admission"]
    need(set(cases) == {"d7", "expiry-lock", "expiry-fsync"}, "required admission cases missing")
    results = {}
    for case, base in cases.items():
        value = s.json(base+"/launcher-output/observations.json")
        runner = s.json(base+"/runner.json")
        source_binding(value["source_files"], root)
        need(value["project"] == project and value["identity"] == identity
             and runner["returncode"] == runner["copy_returncode"] == 0
             and runner["final_stream_witness_ns"] > runner["initial_stream_witness_ns"] > 0,
             "admission runner/identity/witness failure")
        for when in ("before", "after"):
            full_quiescence(s.json(base+"/"+when+"-quiescence.json"))
        jobs, _ = lifecycle(s, base+"/events.jsonl", project, value["context"]["run_id"],
                            3 if case == "d7" else 0, zero=case != "d7")
        if case == "d7":
            result = value["launcher"]
            log = s.read(base+"/launcher-output/launcher.log")
            need(result["launcher_exit"] == result["exit_code"] == 1 and result["classification"] == "FAILED"
                 and result["silver"] is None and value["process_exit"] == 1
                 and value["before"] == value["after"]
                 and value["java_before"] == value["java_after"]
                 and value["wrong_bronze_id"] != value["before"]["bronze"]["snapshot_id"]
                 and b"Bronze snapshot differs from expected receipt; Silver not published" in log,
                 "actual D7 refusal/both publications not established")
            fresh_proof(result["air02_admission"]["proof"], s.json(base+"/attestation.json"), "spark_silver")
            need(sorted(job["exit_code"] for job in jobs.values()) == ["0", "0", "1"], "D7 reader/writer exits differ")
        else:
            record = value["record"]
            need(value["outcome"]["launcher_exit"] == 65 and value["outcome"]["classification"] == "BLOCKED"
                 and value["writer_popen_calls"] == [] and value["pending_after"] is None
                 and record["entry_report_valid"] is True, "expiry did not block before writer")
            if case == "expiry-lock":
                need(record["first_blocked_report_fresh"] and record["first_blocked_holder_same_inode"]
                     and record["blocking_errors"] > 0 and record["acquired_report_expired"]
                     and record["acquire_request_ns"] <= record["first_blocked_ns"] < record["holder_release_ns"] <= record["acquired_ns"]
                     and any("resource observation is stale" in note for note in value["outcome"]["notes"]),
                     "actual fresh-lock-wait expiry not established")
            else:
                need(record["durable_intent"] and record["lock_excluded_other_holder"]
                     and record["fsync_delay_seconds"] > 0
                     and any("not dispatched: resource admission expired before dispatch" in note for note in value["outcome"]["notes"]),
                     "real persistence/expired dispatch guard not established")
        results[case] = "PASS"
    return results


def verify_demands(s, root, identity, project):
    cases = s.index["demand"]
    need(set(cases) == DEMAND_CASES, "required capacity cases missing")
    reasons = {"physical-bytes-demand": "insufficient capacity bytes in windows_physical",
               "virtual-bytes-demand": "insufficient capacity bytes in docker_virtual",
               "virtual-inodes-demand": "insufficient capacity inodes in docker_virtual"}
    for case, base in cases.items():
        value = s.json(base+"/launcher-output/summary.json")
        source_binding(value["source_files"], root)
        baseline = s.json(base+"/launcher-output/actual-baseline-report.json")
        modified = s.json(base+"/launcher-output/declared-demand-report.json")
        need(baseline["identity"] == value["identity"] == identity, "capacity identity mismatch")
        expected = dict(baseline, stage_demands=modified["stage_demands"])
        need(expected == modified and {k: v for k, v in baseline["stage_demands"].items() if k != "download_trip_history"}
             == {k: v for k, v in modified["stage_demands"].items() if k != "download_trip_history"}, "actual metrics or unrelated demand changed")
        need(value["outcome"]["launcher_exit"] == 65 and value["outcome"]["classification"] == "BLOCKED"
             and any(reasons[case] in note for note in value["outcome"]["notes"])
             and value["intent_create_calls"] == value["writer_popen_calls"] == []
             and value["pending_after"] is None and value["fault"]["actual_physical_exhaustion"] is False,
             "capacity failure reason or zero-dispatch witness missing")
        fresh_proof(value["baseline_proof"], baseline, "download_trip_history")
        lifecycle(s, base+"/events.jsonl", project, value["context"]["run_id"], 0, zero=True)
        full_quiescence(s.json(base+"/after-quiescence.json"))
    return {"cases": 3, "scope": "actual metrics plus declared-demand refusal; not physical exhaustion"}


def verify_cleanup(s, root, project, f):
    cases = s.index["cleanup"]
    need(set(cases) == {"queued-all-none", "mixed-scheduled-never-started"}, "both P2 cleanup cases required")
    for name, base in cases.items():
        result = s.json(base+"/control.json")
        need(result["case"] == name and result["project"] == project
             and result["source_files"] == f.manifest()
             and result["control_sha256"] == file_sha(root/"tests/integration/air02_cleanup_controls.py"), "cleanup control/source differs")
        initial = result["before_cancel"]
        need(not f.metadata_stopped(initial), "control did not reproduce nonterminal metadata")
        if name == "queued-all-none":
            need(initial["run_state"] == "queued" and set(initial["task_states"]) == set(f.G.TASKS)
                 and all(v is None for v in initial["task_states"].values()), "queued/allNone not reproduced")
        else:
            need("scheduled" in initial["task_states"].values() and None in initial["task_states"].values(),
                 "mixed scheduled/never-started not reproduced")
        if name == "queued-all-none":
            drift = result["receiver_config_drift"]
            need(type(drift["returncode"]) is int and drift["returncode"] != 0 and drift["diagnostic"] is True
                 and drift["metadata_unchanged"] is True and drift["metadata_before"] == drift["metadata_after"]
                 and drift["metadata_after"]["run_state"] == "queued"
                 and set(drift["metadata_after"]["task_states"]) == set(f.G.TASKS)
                 and all(state is None for state in drift["metadata_after"]["task_states"].values()),
                 "direct manual receiver config-drift protection missing")
        pending = s.json(base+"/first-cleanup/physical-stop-metadata-pending.json")
        need(result["first_cleanup_error"] and pending["physical_stop_confirmed"] is True
             and pending["metadata_terminal_confirmed"] is False and pending["full_cleanup_confirmed"] is False,
             "cleanup incorrectly accepted physical-only stop")
        manual = result["manual_finalization"]
        need(manual["full_cleanup_confirmed"] is True and f.stopped(manual["after"])
             and manual["after"]["run_state"] == "failed", "manual step lacks terminal postcondition")
        need(result["second_cleanup_error"] is None and f.stopped(result["final_observation"]),
             "final cleanup remains incomplete")
        lifecycle(s, base+"/events.jsonl", project, result["run_id"], 0, zero=True)
        full_quiescence(s.json(base+"/full-quiescence.json"))
    return {name: "PASS" for name in cases}


def verify_regression(s, root):
    base = s.index["legacy"]
    before = s.json(base+"/runtime-source-before.json")
    need(before == s.json(base+"/runtime-source-after.json"), "legacy source changed during regression")
    source_binding(before, root, ("infra/airflow/launcher/citibike_job.py",))
    run = s.json(base+"/runner-summary.json")
    counts = s.json(base+"/e2e/summary.json")
    need(run["returncode"] == 0 and run["runtime_source_identical"] and run["shared_tags_unchanged"]
         and counts["passed"] >= 135 and counts["failed"] == 0
         and run["harness_summary"]["passed"] == counts["passed"], "legacy main suite not complete PASS")
    companion = s.json(base+"/companions-r2/summary.json")
    names = {"lifecycle", "retry-race", "start-timeout", "start-cancel", "start-client-exit",
             "start-kill-prestart", "start-unknown-cleanup", "late-stop-recover", "late-stop-refuse", "private-daemon"}
    need(set(companion["required"]) == names and len(companion["cases"]) == len(names)
         and {r["case"] for r in companion["cases"]} == names
         and all(r["verdict"] == "PASS" and r["checks"] > 0 for r in companion["cases"])
         and companion["runtime_source_identical"] and companion["shared_tags_unchanged"], "legacy/N1 fault group incomplete")
    raw_groups = s.index["legacy_raw_results"]
    need(set(raw_groups) == names, "individual legacy/N1 assertion artifacts missing")
    for group in companion["cases"]:
        result = s.json(raw_groups[group["case"]])
        if group["case"] in ("late-stop-recover", "late-stop-refuse"):
            observations = [row for row in result["calls"] if "inspect_number" in row]
            refused = group["case"] == "late-stop-refuse"
            need(result["source_sha256"] == file_sha(root/"infra/airflow/launcher/citibike_job.py")
                 and len(observations) >= 3 and observations[0]["running"] is None
                 and observations[1]["running"] is None and observations[2]["running"] is True
                 and result["launcher_exit"] == (68 if refused else 67)
                 and result["running_after_outcome"] is refused, "real late-stop regression inconsistent")
        elif isinstance(result, list):
            assertions = result
            need(len(assertions) == group["checks"] and all(row.get("result") == "PASS" for row in assertions),
                 "legacy assertion list incomplete/non-PASS")
        elif isinstance(result.get("checks"), dict):
            need(result.get("safety_status") == "PASS" and len(result["checks"]) == group["checks"]
                 and all(flag is True for flag in result["checks"].values()), "N1 raw safety assertions incomplete")
        else:
            assertions = result.get("records")
            need(result.get("pass") is True and isinstance(assertions, list)
                 and len(assertions) == group["checks"] and all(row.get("pass") is True for row in assertions),
                 "legacy raw records incomplete/non-PASS")
    need(s.read(base+"/shared-image-ids-before.txt") == s.read(base+"/shared-image-ids-after.txt"),
         "shared image IDs changed during legacy regression")
    return {"passed": counts["passed"], "failed": 0, "fault_groups": 10, "source_files": len(before)}


def verify_timing(s, root, identity):
    config = s.index["timing"]
    matrix = s.json(config["matrix"])
    passed = {row["case"] for row in matrix["cases"] if row["verdict"] == "PASS"}
    need(TIMING_CASES <= passed, "supported timing/cancellation case missing or non-PASS")
    original = [row for row in matrix["cases"] if row["case"] == "scheduler-term-recreate"]
    need(len(original) == 1 and original[0]["verdict"] == "BLOCKED", "original busyTERM failure must remain explicit")
    decision = s.json(config["owner_decision"])
    need("Duyệt A và kiểm thử quy trình drain cùng recovery." in json.dumps(decision, ensure_ascii=False),
         "actual OwnerA operating-contract decision missing")
    matrix_scope = s.json(config["matrix_scope"])
    source_binding(matrix_scope["source_files"], root, ("infra/airflow/launcher/citibike_job.py",))
    need(matrix_scope["launcher_identity"]["identity"]["images"] == identity["images"],
         "timing matrix immutable image applicability differs")
    controls = config["owner_a"]
    need(set(controls) == {"positive", "negative", "raw-recovery"}, "OwnerA controls incomplete")
    runners = {}
    for name, base in controls.items():
        runner = s.json(base+"/runner.json")
        result = s.json(base+"/case/summary.json")
        applicable = s.json(base+"/case/identity.json")
        source_binding(applicable["source_files"], root, ("infra/airflow/launcher/citibike_job.py",))
        need(applicable["launcher_identity"]["identity"]["images"] == identity["images"]
             and applicable["owner_scope_sha256"] == runner["owner_scope_sha256"],
             "OwnerA source/image/proof provenance differs")
        need(type(runner["returncode"]) is int and runner["returncode"] == 0
             and runner["status"] == "COMPLETED" and result["verdict"] == "CONTROL_OBSERVED",
             "supported OwnerA control not established")
        runners[runner["owner_scope_sha256"]] = runner
        if name == "negative":
            need(result["drain_verdict"] == "BLOCKED" and result["same_scheduler_alive_paused"] is True
                 and result["writer_quiescence_claim"] is False, "short-deadline control incorrectly accepted shutdown")
        if name == "raw-recovery":
            need(result["actual_replacement_attempt"] == 2 and result["zero_replacement_overlap"] is True,
                 "raw TERM replacement safety missing")
    seen = set()
    for name in config["reviews"]:
        review = s.json(name)
        need(review["blocking_findings"] == [] and review["result"] == "CONTROL_OBSERVED_CORROBORATED",
             "supported timing independent review has blocker/non-PASS")
        owner_sha = review["owner_scope_sha256"]
        need(owner_sha in runners and owner_sha not in seen, "missing/duplicate timing review provenance")
        seen.add(owner_sha)
        runner = runners[owner_sha]
        if "accepted_core_sha256" in review:
            need(review["accepted_core_sha256"] == file_sha(root/"infra/airflow/launcher/citibike_job.py"),
                 "reviewed core differs")
        if "scheduler_image" in review:
            need(review["scheduler_image"] == identity["images"]["airflow-scheduler"]["id"], "timing image differs")
        expected_base = runner.get("source_files", runner.get("base_source_files"))
        need(review.get("source_files", review.get("reviewed_base_source_files")) == expected_base,
             "reviewed control executable manifest differs")
        for filename, expected in expected_base.items():
            need(hashlib.sha256(s.read(config["planned_base"]+"/"+filename)).hexdigest() == expected,
                 "planned-drain control source changed")
        if "raw_source_files" in runner:
            need(review["raw_source_files"] == runner["raw_source_files"], "raw recovery driver differs")
            for filename, expected in runner["raw_source_files"].items():
                need(hashlib.sha256(s.read(config["raw_base"]+"/"+filename)).hexdigest() == expected,
                     "raw recovery executable source changed")
    need(seen == set(runners) and s.read(config["worksheet"]), "timing worksheet/reviews missing")
    bounded = s.json(config["bounded_reader"])
    need(len(bounded["cases"]) == 5 and all(row["verdict"] == "PASS" for row in bounded["cases"]),
         "bounded reader cases incomplete")
    for name, expected in bounded["source_hashes"].items():
        path = Path(name)
        need(root in path.parents and file_sha(path) == expected, "bounded reader source drift")
    return {"supported_matrix_cases": 8, "owner_a_controls": 3, "original_busy_term": "BLOCKED_RETAINED",
            "applicability": "same runtime sources/immutable images; timing-only overlay is explicitly retained"}



def unittest_count(text):
    summaries = list(re.finditer(r"^Ran ([0-9]+) tests? in [0-9.]+s\r?$", text, re.M))
    need(summaries, "unittest summary missing")
    summary = summaries[-1]
    tail = text[summary.end():].lstrip().splitlines()
    need(int(summary.group(1)) > 0 and tail and tail[0] == "OK", "final unittest result failed, empty or skipped")
    return int(summary.group(1))


def verify_tests(s, root, identity):
    tests = s.index["tests"]
    need(set(tests) == REQUIRED_TESTS, "current required test/quality records missing")
    for name, record in tests.items():
        meta = s.json(record["metadata"])
        binding = s.json(record["binding"])
        need(type(meta["returncode"]) is int and meta["returncode"] == 0 and meta.get("command"), "test command failed or unrecorded: " + name)
        need(binding["candidate_source_files"] == candidate_manifest(root), "test applicability source differs: " + name)
        expected = identity["images"]["airflow-scheduler" if name == "airflow" else "trip-downloader"]["id"]
        need(binding["image_id"] == expected, "test image differs: " + name)
        text = s.read(record["stdout"]).decode("utf-8")
        if name in ("pure", "airflow", "p2-focused"):
            count = unittest_count(text)
            need(count >= {"pure": 498, "airflow": 31, "p2-focused": 37}[name],
                 "required baseline test count missing: " + name)
            command = meta["command"]
            need(command[:2] == ["docker", "run"] and expected in command and "--network=none" in command
                 and "--read-only" in command, "test command/image/isolation contract differs")
            if name in ("pure", "airflow"):
                need(command[command.index(expected)+1:] == ["-B", "-m", "unittest", "discover", "-s",
                     "tests/unit" if name == "pure" else "tests/airflow", "-p", "test_*.py", "-v"],
                     "full mandatory unittest discovery command differs")
        elif name == "ruff":
            need("All checks passed!" in text, "pinned Ruff result missing")
        else:
            need("AIR02_SYNTAX_PASS" in text, "Python/Bash syntax result missing")
    return {name: "PASS" for name in tests}


def verify(index_path, runtime, root=ROOT, live=None):
    s = Store(index_path)
    index = s.index
    project = index.get("project", "")
    need(index.get("contract_version") == 1 and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest", project),
         "owned versioned evidence index required")
    need(index.get("candidate_source_files") == candidate_manifest(root), "final candidate manifest drift")
    identity = index["runtime_identity"]
    need(identity == runtime and identity["project"] == project, "actual current source/image/deployment identity differs")
    s.verify_all()
    f = fixture_module(root)
    need(type(live) is dict and live.get("contract_version") == 1, "current runtime quiescence observation required")
    age = (datetime.datetime.now(datetime.timezone.utc)-stamp(live["observed_at"])).total_seconds()
    state = live.get("observation", {})
    need(-5 <= age <= 120 and state.get("paused") is True and state.get("active_runs") == 0
         and state.get("unsafe_unpaused_dags") == [] and f.stopped(state),
         "current physical/process or terminal metadata quiescence unconfirmed/stale")
    details = {"current_quiescence": {"verdict": "PASS", "observed_at": live["observed_at"],
                                     "age_seconds": age, "physical_and_terminal_metadata": True}}
    details["actual_eight_task_transport_and_resource_smoke"] = verify_chain(s, root, identity, project, f)
    details["d7_and_final_admission_expiry"] = verify_admission(s, root, identity, project)
    details["capacity_demand_refusal"] = verify_demands(s, root, identity, project)
    details["cleanup_terminal_metadata"] = verify_cleanup(s, root, project, f)
    details["legacy_and_n1"] = verify_regression(s, root)
    details["supported_timing_cancellation"] = verify_timing(s, root, identity)
    details["final_candidate_tests_quality"] = verify_tests(s, root, identity)
    need(file_sha(index_path) == s.index_sha256 and index["candidate_source_files"] == candidate_manifest(root),
         "index or final candidate changed during verification")
    return {"contract_version": 1, "verdict": "PASS", "scope": "GATE_A_FEASIBILITY_ONLY",
            "project": project, "candidate_source_files": index["candidate_source_files"],
            "runtime_identity": identity, "checks": details, "artifact_count": len(s.pins),
            "evidence_index_sha256": s.index_sha256, "approved_for_scheduler_matrix": False,
            "acceptance_ready": False, "review_required": "final independent review before Gate B",
            "deferred": ["full scheduler/publication/recovery matrix", "physical/persistence faults", "real M1-M2-M1"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-index", type=Path, required=True)
    parser.add_argument("--runtime-identity", type=Path, required=True)
    parser.add_argument("--runtime-state", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    need(not args.output.exists(), "fresh verifier output required")
    result = {"contract_version": 1, "verdict": "BLOCKED", "acceptance_ready": False,
              "approved_for_scheduler_matrix": False}
    try:
        rows = [line.split(" ", 1)[1] for line in args.runtime_identity.read_text().splitlines()
                if line.startswith("AIR02_RUNTIME_IDENTITY ")]
        need(len(rows) == 1, "one actual runtime identity observation required")
        state_rows = [line.split(" ", 1)[1] for line in args.runtime_state.read_text().splitlines()
                      if line.startswith("AIR02_RUNTIME_STATE ")]
        need(len(state_rows) == 1, "one actual current quiescence observation required")
        result = verify(args.evidence_index, parse(rows[0]), live=parse(state_rows[0]))
        code = 0
    except Exception as exc:
        result["reason"] = type(exc).__name__ + ": " + str(exc)
        code = 3
    args.output.write_text(json.dumps(result, sort_keys=True, indent=2) + "\n")
    print("AIR02_FEASIBILITY_RESULT " + json.dumps(result, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
