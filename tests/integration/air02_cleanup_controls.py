"""Owned paused Airflow metadata controls; never unpauses or launches Batch work."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("_cleanup_control_fixture", ROOT/"tests/integration/air02_targeted_fixture.py")
F = importlib.util.module_from_spec(spec)
spec.loader.exec_module(F)
CASES = ("queued-all-none", "mixed-scheduled-never-started")


def setup_inside(case, expected_sha, expected_run):
    # Exact source/readonly scope guard executes before any metadata mutation.
    F.inside("authorization", expected_sha, expected_run)
    idle = F.inside("idle", expected_sha, expected_run)
    F.need(idle.get("paused") is True and not idle.get("unsafe_unpaused_dags")
           and not idle.get("active_runs") and idle.get("run_exists") is False and F.stopped(idle),
           "initial complete paused quiescence and absent exact run required")
    from airflow.models import DagBag, DagRun, TaskInstance
    from airflow.utils.session import create_session
    from airflow.utils import timezone
    from airflow.utils.types import DagRunType
    bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False, safe_mode=False)
    F.need(not bag.import_errors and set(bag.dags) == {F.DAG}, "production DAG required")
    dag = bag.dags[F.DAG]
    before = F.binding(F.SCOPE, idle_project())
    F.need(before["sha256"] == expected_sha and before["run"]["run_id"] == expected_run,
           "setup source/run authority changed")
    with create_session() as session:
        F.need(session.query(DagRun).filter_by(dag_id=F.DAG, run_id=expected_run).count() == 0,
               "refusing existing run")
        when = timezone.utcnow()
        dag.create_dagrun(run_id=expected_run, run_type=DagRunType.MANUAL,
                          execution_date=when, data_interval=(when, when),
                          state="queued" if case == CASES[0] else "running",
                          external_trigger=True, conf={"month": "2026-01"}, session=session)
        rows = session.query(TaskInstance).filter_by(dag_id=F.DAG, run_id=expected_run).all()
        F.need(len(rows) == 8 and all(ti.state is None and ti.pid is None and ti.job_id is None for ti in rows),
               "metadata fixture did not create exactly eight never-started tasks")
        if case == CASES[1]:
            [ti for ti in rows if ti.task_id == "validate_parameters"][0].set_state("scheduled", session=session)
    return F.inside("idle", expected_sha, expected_run)


def idle_project():
    import os
    return os.environ.get("CITIBIKE_COMPOSE_PROJECT", "")


def witness(driver, collector, path):
    before = time.time_ns()
    driver.cmd(["docker", "exec", driver.scheduler, "true"])
    deadline = time.monotonic()+15
    while time.monotonic() < deadline:
        F.need(collector.poll() is None, "event collector exited")
        raw = path.read_bytes()
        F.need(len(raw) <= 67108864, "event bound exceeded")
        complete = raw.splitlines() if raw.endswith(b"\n") else raw.splitlines()[:-1]
        rows = [json.loads(line) for line in complete]
        if any(r.get("timeNano", 0) >= before and r.get("Actor", {}).get("ID") == driver.scheduler
               and r.get("Action", "").startswith("exec_die") for r in rows):
            return time.time_ns()
        time.sleep(.1)
    raise RuntimeError("fresh ordered event witness missing")


def execute(args):
    F.need(args.case in CASES and args.output.is_absolute() and not args.output.exists(), "fresh control/case required")
    F.need(F.ROOT not in args.output.resolve().parents, "evidence outside source required")
    args.output.mkdir()
    control_out = args.output
    args.output = control_out/"first-cleanup"
    args.output.mkdir()
    args.cleanup_seconds = 120
    driver = F.Fixture(args)
    streams = []
    collector = None
    result = {"case": args.case, "project": args.project, "verdict": "BLOCKED",
              "acceptance_ready": False, "scope": "actual paused metadata fixtures; no task execution or business matrix"}
    try:
        driver.preflight()
        token = driver.initial_binding
        result.update(run_id=driver.run_id, source_files=F.manifest(),
                      control_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                      scope_sha256=token["sha256"])
        streams = [(control_out/"events.jsonl").open("wb"), (control_out/"events.stderr").open("wb")]
        collector = subprocess.Popen(["docker", "events", "--since", str(int(time.time())-1),
            "--filter", "type=container", "--filter", "label=com.docker.compose.project="+args.project,
            "--format", "{{json .}}"], stdout=streams[0], stderr=streams[1])
        result["initial_stream_witness_ns"] = witness(driver, collector, control_out/"events.jsonl")
        command = ["docker", "exec", driver.scheduler, "python3", "-B", str(Path(__file__).resolve()),
                   "--inside-setup", args.case, "--expected-scope-sha256", token["sha256"],
                   "--expected-run-id", driver.run_id]
        raw = driver.mutate(command, "setup-paused-metadata-control")
        lines = [line.split(" ", 1)[1] for line in raw.splitlines() if line.startswith("AIR02_CLEANUP_SETUP ")]
        F.need(len(lines) == 1, "actual metadata setup response missing")
        before = json.loads(lines[0])
        result["before_cancel"] = before
        F.need(not F.metadata_stopped(before), "control metadata was already terminal")
        if args.case == CASES[0]:
            F.need(before["run_state"] == "queued" and all(v is None for v in before["task_states"].values()),
                   "queued/allNone not reproduced")
        else:
            F.need("scheduled" in before["task_states"].values() and None in before["task_states"].values(),
                   "mixed scheduled/never-started not reproduced")
        driver.triggered = True
        # Parent owns event capture through BOTH cleanup phases and the explicit manual step.
        result["first_cleanup_error"] = driver.cleanup(True)
        F.need(result["first_cleanup_error"] and "metadata not terminal" in result["first_cleanup_error"],
               "physical-only cleanup incorrectly succeeded or unrelated failure")
        pending = json.loads((args.output/"physical-stop-metadata-pending.json").read_text())
        F.need(pending["physical_stop_confirmed"] and not pending["full_cleanup_confirmed"],
               "explicit physical-only witness missing")
        F.need(not (args.output/"process-exit-witness.json").exists(), "premature full cleanup witness")
        if args.case == CASES[0]:
            # Exercise the DOCUMENTED DIRECT receiver, bypassing wrapper config revalidation.
            prior = driver.remote("idle")
            driver.revalidate()
            argv = ["docker", "exec", "-e", "AIRFLOW__CORE__EXECUTOR=SequentialExecutor", driver.scheduler,
                    "python3", "-B", str(ROOT/"tests/integration/air02_targeted_fixture.py"),
                    "--inside", "finalize-cancel", "--expected-scope-sha256", token["sha256"],
                    "--expected-run-id", driver.run_id]
            attempted = subprocess.run(argv, capture_output=True, text=True, check=False)
            (driver.out/"direct-config-drift.stdout").write_text(attempted.stdout)
            (driver.out/"direct-config-drift.stderr").write_text(attempted.stderr)
            after_drift = driver.remote("idle")
            unchanged = (prior["run_state"] == after_drift["run_state"] == "queued"
                         and prior["task_states"] == after_drift["task_states"]
                         and all(state is None for state in after_drift["task_states"].values()))
            result["receiver_config_drift"] = {"command": argv, "returncode": attempted.returncode,
                "diagnostic": "manual metadata finalization authority/config changed" in attempted.stderr,
                "metadata_before": {"run_state": prior["run_state"], "task_states": prior["task_states"]},
                "metadata_after": {"run_state": after_drift["run_state"], "task_states": after_drift["task_states"]},
                "metadata_unchanged": unchanged}
            F.need(attempted.returncode != 0 and result["receiver_config_drift"]["diagnostic"] and unchanged,
                   "direct receiver accepted config drift or mutated queued metadata")
        # Owner accepts a guarded manual operation; invoke the same fixed public harness transport.
        manual = driver.remote("finalize-cancel")
        result["manual_finalization"] = manual
        F.need(manual["full_cleanup_confirmed"] and F.stopped(manual["after"]), "manual postcondition missing")
        driver.out = control_out/"second-cleanup"
        driver.out.mkdir()
        result["second_cleanup_error"] = driver.cleanup(True)
        F.need(result["second_cleanup_error"] is None, "terminal metadata still rejected")
        result["final_observation"] = driver.remote("idle")
        F.need(F.stopped(result["final_observation"]), "final physical/metadata quiescence unknown")
        result["final_stream_witness_ns"] = witness(driver, collector, control_out/"events.jsonl")
        rows = [json.loads(line) for line in (control_out/"events.jsonl").read_text().splitlines()]
        F.need(not any(row.get("Action") in ("create", "start") for row in rows), "unexpected job/container dispatch")
        result["verdict"] = "CONTROL_OBSERVED"
        code = 0
    except Exception as exc:
        result["reason"] = type(exc).__name__+": "+str(exc)
        result["manual_recovery_may_be_required"] = driver.triggered
        code = 1
    finally:
        if collector:
            collector.terminate()
            try:
                collector.wait(timeout=10)
            except subprocess.TimeoutExpired:
                collector.kill()
                collector.wait(timeout=5)
        for stream in streams:
            stream.close()
        (control_out/"control.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result))
    return code


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inside-setup", choices=CASES)
    parser.add_argument("--expected-scope-sha256")
    parser.add_argument("--expected-run-id")
    parser.add_argument("--case", choices=CASES)
    parser.add_argument("--project")
    parser.add_argument("--scope-proof", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.inside_setup:
        print("AIR02_CLEANUP_SETUP "+json.dumps(setup_inside(args.inside_setup, args.expected_scope_sha256, args.expected_run_id)))
    else:
        raise SystemExit(execute(args))
