#!/usr/bin/env python3
"""Citibike Airflow job launcher (INF-03, AIR-01). Design: docs/air01-job-launch.md.

Airflow tasks run this script through BashOperator (`exec python3 .../citibike_job.py ...`).
It starts one allowlisted Batch job as a one-off container of the Citibike Compose project:

    docker compose -p <project> --project-directory <repo> -f <files> --profile tools \
        run --no-deps -T --name <job id> --label org.citibike.airflow.*=... -e ... <service>

Guarantees:
  * no shell anywhere: argv lists only; job, month, project and Compose files are validated
    before any Docker call (exit 64);
  * single writer: refuses to start while another Batch one-off container or Batch Spark
    application is active (exit 65). Only a container left by an earlier attempt of the same
    Airflow task (same dag_id, run_id, task_id) is stopped automatically;
  * cancellation: SIGTERM (Airflow on_kill: mark failed, clear, execution_timeout) or the
    launcher's own deadline stops the container by name (`docker stop -t <grace>`) and then
    confirms that the container and its Spark application are gone (exit 67; 68 if either
    cannot be confirmed: an operator must look before anything is rerun);
  * the job's exit code is read with `docker inspect`, never inferred from the Compose client;
  * the last stdout line is `CITIBIKE_RESULT <json>`, which BashOperator pushes to XCom.

The `gate` command is the Silver publication gate: it runs the Silver status command and
accepts only COMPLETE whose run id and Bronze snapshot are those of the Silver run reported
by the `silver` task of the same DAG run (exit 0; otherwise 71).

Standard library only: runs in the Airflow image and under tests/unit.
"""
from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

# --- exit codes (any non-zero fails the Airflow task: skip_on_exit_code=None) ---------
EXIT_OK = 0
EXIT_USAGE = 64            # invalid arguments or configuration; nothing was launched
EXIT_BLOCKED = 65          # another Batch writer/reader is active; nothing was launched
EXIT_LAUNCH_FAILED = 66    # the container was never created
EXIT_STOPPED = 67          # timeout or cancellation; container and Spark app confirmed gone
EXIT_STOP_UNCONFIRMED = 68  # timeout or cancellation; could not confirm the job stopped
EXIT_INFRA = 69            # check-infra: required services not ready
EXIT_CONTRACT = 70         # job exited 0 without the output its contract promises
EXIT_GATE_REJECTED = 71    # Silver publication is not the expected COMPLETE publication

RESULT_PREFIX = "CITIBIKE_RESULT "
LABEL = "org.citibike"
COMPOSE_PROJECT_LABEL = "com.docker.compose.project"
COMPOSE_SERVICE_LABEL = "com.docker.compose.service"
COMPOSE_ONEOFF_LABEL = "com.docker.compose.oneoff"

MONTH_RE = re.compile(r"\A[0-9]{4}-(0[1-9]|1[0-2])\Z")  # [0-9]: \d also matches non-ASCII digits
PROJECT_RE = re.compile(r"\A(citibike|[a-z0-9][a-z0-9_-]{0,50}-itest)\Z")
COMPOSE_FILE_RE = re.compile(r"\A[A-Za-z0-9_][A-Za-z0-9_./-]*\.ya?ml\Z")
AIRFLOW_ID_RE = re.compile(r"\A[A-Za-z0-9_.-]{1,250}\Z")
RUN_ID_RE = re.compile(r"\A[\x21-\x7e]{1,250}\Z")   # printable ASCII, no spaces or newlines
SILVER_RUN_ID_RE = re.compile(r"\A[0-9a-f]{32}\Z")  # uuid4().hex in batch/jobs/trips_silver.py

# One-off containers of these services are Batch jobs: none may overlap another.
GUARDED_SERVICES = frozenset({
    "trip-downloader", "spark-batch", "spark-batch-silver", "dbt",
    "air01-probe", "air01-spark-probe",  # AIR-01 test services (tests/integration/air01.compose.yml)
})
# Spark application names of Batch jobs (batch/jobs/*.py, tests/integration/silver_crash.py).
BATCH_APP_PREFIX = "citibike-trips-"
PROBE_SCENARIOS = ("exit0", "exit1", "exit99", "exit137", "sleep", "ignore-term")
SPARK_SUBMIT = ("--master", "spark://spark-master:7077", "--deploy-mode", "client",
                "--conf", "spark.driver.bindAddress=0.0.0.0")


@dataclasses.dataclass(frozen=True)
class Job:
    name: str
    service: str
    role: str                       # writer | reader
    month: bool = False             # TRIP_START_MONTH = TRIP_END_MONTH = --month
    env: Tuple[Tuple[str, str], ...] = ()
    command: Tuple[str, ...] = ()   # empty: the service's own Compose command
    parse: Optional[str] = None     # silver-ok | silver-status
    test_only: bool = False


def _spark_command(service: str, script: str, *args: str) -> Tuple[str, ...]:
    return SPARK_SUBMIT + ("--conf", f"spark.driver.host={service}", script) + args


JOBS: Dict[str, Job] = {j.name: j for j in (
    Job("download", "trip-downloader", "writer", month=True),
    Job("bronze", "spark-batch", "writer", month=True),
    Job("silver", "spark-batch-silver", "writer", parse="silver-ok"),
    Job("silver-status", "spark-batch-silver", "reader", env=(("SILVER_STATUS_ONLY", "1"),),
        parse="silver-status"),
    # AIR-01 experiments only (CITIBIKE_ENABLE_TEST_JOBS=1).
    Job("probe", "air01-probe", "writer", test_only=True),
    Job("spark-probe", "air01-spark-probe", "writer", test_only=True),
    Job("silver-crash", "spark-batch-silver", "writer", test_only=True,
        command=_spark_command("spark-batch-silver", "/opt/project/tests/integration/silver_crash.py",
                               "air01-crash-run")),
)}


class UsageError(Exception):
    pass


# --- validation and configuration ----------------------------------------------------

def validate_month(value: Optional[str]) -> str:
    if value is None or not MONTH_RE.match(value):
        raise UsageError(f"month must be YYYY-MM with month 01-12, got {value!r}")
    return value


@dataclasses.dataclass(frozen=True)
class Config:
    repo: str
    project: str
    compose_files: Tuple[str, ...]
    spark_master_url: str
    stop_grace: int
    spark_confirm_seconds: int
    enable_test_jobs: bool
    log_dir: Optional[str] = None   # also write launcher output to <log_dir>/<job id>.log


def load_config(env: Dict[str, str], check_paths: bool = True) -> Config:
    repo = env.get("CITIBIKE_HOST_REPO", "")
    if not repo or not os.path.isabs(repo):
        raise UsageError("CITIBIKE_HOST_REPO must be the absolute host path of the repository")
    repo = repo.rstrip("/") or "/"
    project = env.get("CITIBIKE_COMPOSE_PROJECT", "")
    if not PROJECT_RE.match(project):
        raise UsageError(f"CITIBIKE_COMPOSE_PROJECT must be 'citibike' or end in -itest, got {project!r}")
    files = tuple(f.strip() for f in env.get(
        "CITIBIKE_COMPOSE_FILES", "docker-compose.yml,infra/airflow/compose.launcher.yml").split(",") if f.strip())
    if not files or files[0] != "docker-compose.yml":
        raise UsageError("CITIBIKE_COMPOSE_FILES must start with docker-compose.yml")
    for f in files:
        if not COMPOSE_FILE_RE.match(f) or ".." in f.split("/"):
            raise UsageError(f"invalid Compose file {f!r}: a relative path inside the repository")
    if check_paths:
        if not os.path.isfile(os.path.join(repo, "docker-compose.yml")):
            raise UsageError(f"{repo}/docker-compose.yml not found: is the repository mounted at its host path?")
        for f in files:
            if not os.path.isfile(os.path.join(repo, f)):
                raise UsageError(f"Compose file {repo}/{f} not found")
    try:
        grace = int(env.get("CITIBIKE_STOP_GRACE_SECONDS", "30"))
        confirm = int(env.get("CITIBIKE_SPARK_CONFIRM_SECONDS", "90"))
    except ValueError as exc:
        raise UsageError(f"invalid number: {exc}") from exc
    if not 1 <= grace <= 600 or not 1 <= confirm <= 600:
        raise UsageError("CITIBIKE_STOP_GRACE_SECONDS and CITIBIKE_SPARK_CONFIRM_SECONDS must be 1..600")
    url = env.get("CITIBIKE_SPARK_MASTER_URL", "http://spark-master:8080")
    if not re.match(r"\Ahttps?://[A-Za-z0-9.-]+(:\d+)?\Z", url):
        raise UsageError(f"invalid CITIBIKE_SPARK_MASTER_URL {url!r}")
    log_dir = env.get("CITIBIKE_LAUNCHER_LOG_DIR") or None
    if log_dir is not None and not os.path.isabs(log_dir):
        raise UsageError("CITIBIKE_LAUNCHER_LOG_DIR must be absolute")
    return Config(repo, project, files, url, grace, confirm, env.get("CITIBIKE_ENABLE_TEST_JOBS") == "1", log_dir)


@dataclasses.dataclass(frozen=True)
class TaskContext:
    dag_id: str
    run_id: str
    task_id: str
    try_number: int


def load_context(env: Dict[str, str]) -> TaskContext:
    """Identity of the Airflow task instance, from the AIRFLOW_CTX_* variables BashOperator exports."""
    dag_id, run_id = env.get("AIRFLOW_CTX_DAG_ID", ""), env.get("AIRFLOW_CTX_DAG_RUN_ID", "")
    task_id, try_number = env.get("AIRFLOW_CTX_TASK_ID", ""), env.get("AIRFLOW_CTX_TRY_NUMBER", "")
    if not AIRFLOW_ID_RE.match(dag_id) or not AIRFLOW_ID_RE.match(task_id):
        raise UsageError("AIRFLOW_CTX_DAG_ID / AIRFLOW_CTX_TASK_ID missing or invalid: run from an Airflow task")
    if not RUN_ID_RE.match(run_id):
        raise UsageError("AIRFLOW_CTX_DAG_RUN_ID missing or invalid")
    if not re.fullmatch(r"[0-9]{1,6}", try_number) or int(try_number) < 1:
        raise UsageError(f"AIRFLOW_CTX_TRY_NUMBER invalid: {try_number!r}")
    return TaskContext(dag_id, run_id, task_id, int(try_number))


def container_name(ctx: TaskContext) -> str:
    """Unique per DAG run, task and attempt; Docker names allow [a-zA-Z0-9][a-zA-Z0-9_.-]."""
    slug = re.sub(r"[^A-Za-z0-9_.-]", "-", ctx.task_id)[:40]
    digest = hashlib.sha256(f"{ctx.dag_id}\n{ctx.run_id}".encode()).hexdigest()[:10]
    return f"citibike-air-{slug}-{digest}-t{ctx.try_number}"


def job_labels(ctx: TaskContext, job: Job) -> List[Tuple[str, str]]:
    return [(f"{LABEL}.airflow.dag_id", ctx.dag_id), (f"{LABEL}.airflow.run_id", ctx.run_id),
            (f"{LABEL}.airflow.task_id", ctx.task_id), (f"{LABEL}.airflow.try_number", str(ctx.try_number)),
            (f"{LABEL}.role", job.role), (f"{LABEL}.job", job.name)]


def compose_base(cfg: Config) -> List[str]:
    argv = ["docker", "compose", "-p", cfg.project, "--project-directory", cfg.repo]
    for f in cfg.compose_files:
        argv += ["-f", f"{cfg.repo}/{f}"]
    return argv + ["--profile", "tools"]


def build_run_argv(cfg: Config, job: Job, ctx: TaskContext, name: str,
                   month: Optional[str] = None, scenario: Optional[str] = None) -> List[str]:
    argv = compose_base(cfg) + ["run", "--no-deps", "-T", "--name", name]
    for key, value in job_labels(ctx, job):
        argv += ["--label", f"{key}={value}"]
    env = [("CITIBIKE_JOB_ID", name)] + list(job.env)
    if job.month:
        env += [("TRIP_START_MONTH", validate_month(month)), ("TRIP_END_MONTH", month)]
    if scenario is not None:
        env.append(("AIR01_SCENARIO", scenario))
    for key, value in env:
        argv += ["-e", f"{key}={value}"]
    return argv + [job.service] + list(job.command)


def resolve_job(cfg: Config, name: str, month: Optional[str], scenario: Optional[str]) -> Job:
    job = JOBS.get(name)
    if job is None or (job.test_only and not cfg.enable_test_jobs):
        raise UsageError(f"unknown job {name!r}")
    if job.month:
        validate_month(month)
    elif month is not None:
        raise UsageError(f"job {name!r} takes no month")
    if job.name == "probe":
        if scenario not in PROBE_SCENARIOS:
            raise UsageError(f"probe scenario must be one of {PROBE_SCENARIOS}, got {scenario!r}")
    elif scenario is not None:
        raise UsageError(f"job {name!r} takes no scenario")
    return job


# --- job output contracts --------------------------------------------------------------

def parse_silver_ok(lines: Iterable[str]) -> Optional[dict]:
    """The `OK: {json}` line trips_silver.py prints after both commits and its own state check."""
    found = None
    for line in lines:
        if line.startswith("OK: "):
            try:
                stats = json.loads(line[4:])
            except ValueError:
                return None
            if not isinstance(stats, dict):
                return None
            found = stats
    if found is None:
        return None
    run_id, bronze = found.get("run_id"), found.get("bronze_snapshot_id")
    if not isinstance(run_id, str) or not SILVER_RUN_ID_RE.match(run_id):
        return None
    if isinstance(bronze, bool) or not isinstance(bronze, int):
        return None
    return {"run_id": run_id, "bronze_snapshot_id": str(bronze)}


def parse_status(lines: Iterable[str]) -> Optional[dict]:
    """The last JSON object with a "state" key that SILVER_STATUS_ONLY=1 prints on stdout."""
    found = None
    for line in lines:
        text = line.strip()
        if not text.startswith('{"state"'):
            continue
        try:
            value = json.loads(text)
        except ValueError:
            continue
        if isinstance(value, dict) and isinstance(value.get("state"), str):
            found = value
    return found


def parse_result_line(text: str) -> dict:
    """A CITIBIKE_RESULT line (as pushed to XCom), or its bare JSON."""
    text = (text or "").strip()
    if text.startswith(RESULT_PREFIX):
        text = text[len(RESULT_PREFIX):]
    try:
        value = json.loads(text)
    except ValueError as exc:
        raise UsageError(f"not a CITIBIKE_RESULT line: {text[:200]!r}") from exc
    if not isinstance(value, dict):
        raise UsageError("CITIBIKE_RESULT is not a JSON object")
    return value


def expected_publication(silver_result: dict) -> dict:
    """What the gate must find: the run id and Bronze snapshot of this DAG run's Silver job."""
    if silver_result.get("job") != "silver" or silver_result.get("classification") != "SUCCEEDED" \
            or silver_result.get("launcher_exit") != 0:
        raise UsageError("the silver task did not report a successful Silver run")
    silver = silver_result.get("silver")
    if not isinstance(silver, dict) or not SILVER_RUN_ID_RE.match(str(silver.get("run_id", ""))) \
            or not re.match(r"\A-?[0-9]+\Z", str(silver.get("bronze_snapshot_id", ""))):
        raise UsageError("the silver task result has no valid run_id / bronze_snapshot_id")
    return {"run_id": silver["run_id"], "bronze_snapshot_id": str(silver["bronze_snapshot_id"])}


def verify_publication(expected: dict, status_exit: Optional[int], status: Optional[dict]) -> Tuple[bool, str]:
    """Silver publication gate (PR #45 consumer contract plus run binding)."""
    if status is None:
        return False, "status command printed no state"
    state = status.get("state")
    if state != "COMPLETE":
        return False, f"publication state is {state}" + (f": {status.get('error')}" if status.get("error") else "")
    if status_exit != 0:
        return False, f"status command exited {status_exit} with state COMPLETE"
    audit, silver = status.get("audit"), status.get("silver")
    if not isinstance(audit, dict) or not isinstance(silver, dict):
        return False, "COMPLETE without audit/silver marks"
    for table, mark in (("audit", audit), ("silver", silver)):
        if mark.get("run_id") != expected["run_id"]:
            return False, (f"{table} run_id {mark.get('run_id')!r} is not this DAG run's Silver run "
                           f"{expected['run_id']!r} (stale or foreign publication)")
        if str(mark.get("bronze_snapshot_id")) != expected["bronze_snapshot_id"]:
            return False, (f"{table} bronze_snapshot_id {mark.get('bronze_snapshot_id')!r} is not "
                           f"{expected['bronze_snapshot_id']!r}")
        if not isinstance(mark.get("snapshot_id"), int):
            return False, f"{table} has no current snapshot id"
    return True, "COMPLETE publication of the expected Silver run"


# --- Docker and Spark access (injected in tests) ---------------------------------------

def _run(argv: Sequence[str], timeout: float) -> subprocess.CompletedProcess:
    return subprocess.run(list(argv), capture_output=True, text=True, timeout=timeout)


class Docker:
    def __init__(self, runner: Callable[[Sequence[str], float], subprocess.CompletedProcess] = _run):
        self.run = runner

    def inspect(self, refs: Sequence[str]) -> List[dict]:
        if not refs:
            return []
        proc = self.run(["docker", "inspect", "--type", "container", *refs], 60)
        if proc.returncode != 0 and not proc.stdout.strip().startswith("["):
            return []
        try:
            return json.loads(proc.stdout or "[]")
        except ValueError:
            return []

    def container(self, name: str) -> Optional[dict]:
        found = self.inspect([name])
        return found[0] if found else None

    def oneoff_containers(self, project: str) -> List[dict]:
        proc = self.run(["docker", "ps", "-a", "-q", "--no-trunc",
                         "--filter", f"label={COMPOSE_PROJECT_LABEL}={project}",
                         "--filter", f"label={COMPOSE_ONEOFF_LABEL}=True"], 60)
        if proc.returncode != 0:
            raise RuntimeError(f"docker ps failed: {proc.stderr.strip()[:500]}")
        return self.inspect(proc.stdout.split())

    def stop(self, name: str, grace: int) -> subprocess.CompletedProcess:
        return self.run(["docker", "stop", "-t", str(grace), name], grace + 60)

    def remove(self, name: str) -> bool:
        return self.run(["docker", "rm", name], 60).returncode == 0

    def logs_tail(self, name: str, lines: int = 40) -> str:
        proc = self.run(["docker", "logs", "--tail", str(lines), name], 60)
        return (proc.stdout + proc.stderr)[-8000:]


def batch_apps(master_json: dict) -> List[str]:
    return sorted(a.get("name", "") for a in master_json.get("activeapps", [])
                  if str(a.get("name", "")).startswith(BATCH_APP_PREFIX))


def fetch_master(url: str, timeout: float = 10) -> dict:
    with urllib.request.urlopen(f"{url}/json/", timeout=timeout) as resp:  # noqa: S310 (fixed http URL)
        return json.loads(resp.read().decode())


# --- preflight: single-writer check ----------------------------------------------------

def _labels(container: dict) -> Dict[str, str]:
    return (container.get("Config") or {}).get("Labels") or {}


def _name(container: dict) -> str:
    return str(container.get("Name", "")).lstrip("/")


def _running(container: dict) -> bool:
    state = container.get("State") or {}
    return bool(state.get("Running")) or state.get("Status") in ("restarting", "paused")


def same_task(container: dict, ctx: TaskContext) -> bool:
    labels = _labels(container)
    try:
        attempt = int(labels.get(f"{LABEL}.airflow.try_number", "0"))
    except ValueError:
        return False
    return (labels.get(f"{LABEL}.airflow.dag_id") == ctx.dag_id
            and labels.get(f"{LABEL}.airflow.run_id") == ctx.run_id
            and labels.get(f"{LABEL}.airflow.task_id") == ctx.task_id
            and attempt < ctx.try_number)


def describe_container(container: dict) -> str:
    labels = _labels(container)
    owner = (f"airflow {labels.get(LABEL + '.airflow.dag_id')}/{labels.get(LABEL + '.airflow.task_id')}"
             f" try {labels.get(LABEL + '.airflow.try_number')} run {labels.get(LABEL + '.airflow.run_id')}"
             if f"{LABEL}.airflow.dag_id" in labels else "not started by Airflow (manual run?)")
    state = container.get("State") or {}
    return (f"{_name(container)} service={labels.get(COMPOSE_SERVICE_LABEL)} status={state.get('Status')} "
            f"started={state.get('StartedAt')} {owner}")


@dataclasses.dataclass
class PreflightPlan:
    reap: List[dict]        # running containers of earlier attempts of this task: stop them (D5)
    block: List[dict]       # any other running Batch container: refuse
    leftovers: List[dict]   # exited containers of earlier attempts of this task: report, then remove
    foreign_exited: List[dict]


def plan_preflight(containers: Iterable[dict], ctx: Optional[TaskContext]) -> PreflightPlan:
    plan = PreflightPlan([], [], [], [])
    for c in containers:
        if _labels(c).get(COMPOSE_SERVICE_LABEL) not in GUARDED_SERVICES:
            continue
        own = ctx is not None and same_task(c, ctx)
        if _running(c):
            (plan.reap if own else plan.block).append(c)
        elif own:
            plan.leftovers.append(c)
        elif f"{LABEL}.airflow.dag_id" in _labels(c):
            plan.foreign_exited.append(c)
    return plan


class _Output:
    """stdout (the Airflow task log) plus an optional per-job file.

    When Airflow kills a task (timeout, mark failed) it calls on_kill and the task process
    exits, closing the pipe this launcher writes to, while the launcher is still stopping the
    container. Writes must then never raise: stdout is dropped, the file keeps the record.
    """

    def __init__(self) -> None:
        self.stdout_ok = True
        self.file = None

    def open_file(self, log_dir: Optional[str], name: str) -> None:
        if not log_dir:
            return
        try:
            os.makedirs(log_dir, exist_ok=True)
            self.file = open(os.path.join(log_dir, f"{name}.log"), "a", encoding="utf-8")
        except OSError:
            self.file = None

    def write(self, text: str) -> None:
        if self.stdout_ok:
            try:
                sys.stdout.write(text)
                sys.stdout.flush()
            except (BrokenPipeError, OSError, ValueError):
                self.stdout_ok = False
        if self.file is not None:
            try:
                self.file.write(text)
                self.file.flush()
            except (OSError, ValueError):
                pass


OUT = _Output()


def log(message: str) -> None:
    OUT.write(f"{_now()} [citibike-job] {message}\n")


def wait_spark_idle(cfg: Config, fetch: Callable[[str], dict], seconds: int) -> Tuple[bool, str]:
    """True once the Spark master lists no Batch application; False if apps remain or it is unreachable."""
    deadline = time.monotonic() + seconds
    last = "not checked"
    while True:
        try:
            apps = batch_apps(fetch(cfg.spark_master_url))
            if not apps:
                return True, "no Batch Spark application active"
            last = f"active Batch Spark applications: {apps}"
        except (OSError, ValueError, urllib.error.URLError) as exc:
            last = f"Spark master unreachable at {cfg.spark_master_url}: {exc}"
        if time.monotonic() >= deadline:
            return False, last
        time.sleep(2)


def preflight(cfg: Config, ctx: Optional[TaskContext], docker: Docker,
              fetch: Callable[[str], dict] = fetch_master) -> Tuple[bool, List[str]]:
    """(ok, notes). Stops only containers of earlier attempts of the same task."""
    notes: List[str] = []
    try:
        plan = plan_preflight(docker.oneoff_containers(cfg.project), ctx)
    except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
        return False, [f"cannot list containers: {exc}"]
    if plan.block:
        return False, ["another Batch job is running: " + describe_container(c) for c in plan.block]
    for c in plan.reap:
        name = _name(c)
        log(f"stopping a container left by an earlier attempt of this task: {describe_container(c)}")
        docker.stop(name, cfg.stop_grace)
        after = docker.container(name)
        if after is not None and _running(after):
            return False, [f"could not stop the earlier attempt's container {name}"]
        plan.leftovers.append(after or c)
        notes.append(f"stopped earlier attempt {name}")
    for c in plan.leftovers:
        name = _name(c)
        state = c.get("State") or {}
        log(f"earlier attempt {name} exited {state.get('ExitCode')} at {state.get('FinishedAt')}; last log lines:")
        OUT.write(docker.logs_tail(name) + "\n")
        if docker.remove(name):
            notes.append(f"removed earlier attempt {name} (exit {state.get('ExitCode')})")
    for c in plan.foreign_exited:
        notes.append("exited Airflow container kept for inspection: " + describe_container(c))
    idle, why = wait_spark_idle(cfg, fetch, cfg.spark_confirm_seconds if plan.reap else 0)
    if not idle:
        return False, notes + [why]
    return True, notes


# --- running a job ---------------------------------------------------------------------

@dataclasses.dataclass
class Outcome:
    launcher_exit: int
    classification: str
    exit_code: Optional[int] = None
    lines: List[str] = dataclasses.field(default_factory=list)
    notes: List[str] = dataclasses.field(default_factory=list)


class StopFlag:
    def __init__(self) -> None:
        self.reason: Optional[str] = None

    def set(self, reason: str) -> None:
        if self.reason is None:
            self.reason = reason


def _signal_stop(flag: StopFlag) -> None:
    def handler(signum, _frame):
        flag.set("cancelled")
        log(f"received signal {signum}: stopping the job")
    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)


def _pump(stream, lines: List[str]) -> None:
    # Keep draining even when stdout is gone, or a full pipe would block the Compose client.
    for line in stream:
        OUT.write(line)
        lines.append(line.rstrip("\n"))


def stop_job(cfg: Config, docker: Docker, name: str, proc: subprocess.Popen,
             fetch: Callable[[str], dict]) -> Tuple[bool, List[str]]:
    """Stop the container by name, end the Compose client, confirm container and Spark app are gone."""
    notes = []
    log(f"docker stop -t {cfg.stop_grace} {name}")
    stopped = docker.stop(name, cfg.stop_grace)
    if stopped.returncode != 0:
        # Not created yet (Compose still starting it) or already gone: end the client, look again.
        notes.append(f"docker stop: {stopped.stderr.strip()[:300]}")
        _end_process(proc, 10)
        time.sleep(2)
        if docker.container(name) is not None:
            docker.stop(name, cfg.stop_grace)
    _end_process(proc, 30)
    after = docker.container(name)
    if after is not None and _running(after):
        return False, notes + [f"container {name} is still running"]
    idle, why = wait_spark_idle(cfg, fetch, cfg.spark_confirm_seconds)
    notes.append(why)
    return idle, notes


def _end_process(proc: subprocess.Popen, seconds: float) -> None:
    try:
        proc.wait(timeout=seconds)
        return
    except subprocess.TimeoutExpired:
        pass
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            return
        try:
            proc.wait(timeout=10)
            return
        except subprocess.TimeoutExpired:
            continue


def run_job(cfg: Config, ctx: TaskContext, job: Job, month: Optional[str], scenario: Optional[str],
            deadline_seconds: int, docker: Docker, flag: StopFlag,
            fetch: Callable[[str], dict] = fetch_master) -> Outcome:
    name = container_name(ctx)
    OUT.open_file(cfg.log_dir, name)
    ok, notes = preflight(cfg, ctx, docker, fetch)
    for note in notes:
        log(note)
    if not ok:
        return Outcome(EXIT_BLOCKED, "BLOCKED", notes=notes)
    if flag.reason:
        return Outcome(EXIT_STOPPED, "CANCELLED_BEFORE_LAUNCH", notes=notes)
    argv = build_run_argv(cfg, job, ctx, name, month, scenario)
    log(f"job {job.name}: container {name}, deadline {deadline_seconds}s")
    log("argv: " + json.dumps(argv))
    lines: List[str] = []
    # Own session: Airflow's killpg on the task's process group reaches only this launcher,
    # which then stops the container itself; the Compose client is never signalled blindly.
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                            bufsize=1, start_new_session=True)
    pump = threading.Thread(target=_pump, args=(proc.stdout, lines), daemon=True)
    pump.start()
    end = time.monotonic() + deadline_seconds
    while proc.poll() is None and flag.reason is None:
        if time.monotonic() >= end:
            flag.set("timeout")
            log(f"deadline of {deadline_seconds}s reached")
            break
        time.sleep(0.5)
    if flag.reason:
        confirmed, stop_notes = stop_job(cfg, docker, name, proc, fetch)
        pump.join(timeout=10)
        container = docker.container(name)
        exit_code = (container.get("State") or {}).get("ExitCode") if container else None
        notes += stop_notes
        if not confirmed:
            return Outcome(EXIT_STOP_UNCONFIRMED, "STOP_UNCONFIRMED", exit_code, lines, notes)
        if container is not None:
            docker.remove(name)
        kind = "TIMEOUT_STOPPED" if flag.reason == "timeout" else "CANCELLED_STOPPED"
        return Outcome(EXIT_STOPPED, kind, exit_code, lines, notes)
    pump.join(timeout=30)
    container = docker.container(name)
    if container is None:
        return Outcome(EXIT_LAUNCH_FAILED, "LAUNCH_FAILED", None, lines,
                       notes + [f"Compose exited {proc.returncode}; container {name} was never created"])
    state = container.get("State") or {}
    if _running(container):  # the client died but the job did not: treat as a stop
        confirmed, stop_notes = stop_job(cfg, docker, name, proc, fetch)
        notes += ["Compose client exited while the container was running"] + stop_notes
        return Outcome(EXIT_STOPPED if confirmed else EXIT_STOP_UNCONFIRMED,
                       "CLIENT_LOST_STOPPED" if confirmed else "STOP_UNCONFIRMED",
                       state.get("ExitCode"), lines, notes)
    exit_code = int(state.get("ExitCode", -1))
    if not docker.remove(name):
        notes.append(f"could not remove container {name}")
    if exit_code != 0:
        return Outcome(exit_code if 0 < exit_code < 256 else 1, "FAILED", exit_code, lines, notes)
    return Outcome(EXIT_OK, "SUCCEEDED", 0, lines, notes)


def emit(result: dict) -> None:
    OUT.write(RESULT_PREFIX + json.dumps(result, sort_keys=True) + "\n")


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def outcome_result(cfg: Config, job: Job, ctx: TaskContext, month: Optional[str], outcome: Outcome,
                   started: str) -> dict:
    result = {"job": job.name, "job_id": container_name(ctx), "project": cfg.project,
              "service": job.service, "month": month, "exit_code": outcome.exit_code,
              "launcher_exit": outcome.launcher_exit, "classification": outcome.classification,
              "started_at": started, "ended_at": _now(), "notes": outcome.notes[-10:]}
    if job.parse == "silver-ok":
        result["silver"] = parse_silver_ok(outcome.lines)
    elif job.parse == "silver-status":
        result["status"] = parse_status(outcome.lines)
    return result


# --- commands --------------------------------------------------------------------------

def cmd_run(args, env, docker: Docker, flag: StopFlag) -> int:
    cfg, ctx = load_config(env), load_context(env)
    job = resolve_job(cfg, args.job, args.month, args.scenario)
    started = _now()
    outcome = run_job(cfg, ctx, job, args.month, args.scenario, args.deadline_seconds, docker, flag)
    result = outcome_result(cfg, job, ctx, args.month, outcome, started)
    if job.parse == "silver-ok" and outcome.launcher_exit == EXIT_OK and result["silver"] is None:
        log("Silver exited 0 without a valid `OK: {...}` line (run_id, bronze_snapshot_id)")
        result.update(launcher_exit=EXIT_CONTRACT, classification="CONTRACT_VIOLATION")
    emit(result)
    return result["launcher_exit"]


def cmd_gate(args, env, docker: Docker, flag: StopFlag) -> int:
    cfg, ctx = load_config(env), load_context(env)
    expected = expected_publication(parse_result_line(env.get("CITIBIKE_SILVER_RESULT", "")))
    log(f"expecting Silver run {expected['run_id']} on Bronze snapshot {expected['bronze_snapshot_id']}")
    job = JOBS["silver-status"]
    started = _now()
    outcome = run_job(cfg, ctx, job, None, None, args.deadline_seconds, docker, flag)
    result = outcome_result(cfg, job, ctx, None, outcome, started)
    result.update(job="gate", expected=expected)
    if outcome.classification in ("BLOCKED", "LAUNCH_FAILED", "STOP_UNCONFIRMED", "TIMEOUT_STOPPED",
                                  "CANCELLED_STOPPED", "CANCELLED_BEFORE_LAUNCH", "CLIENT_LOST_STOPPED"):
        result["verdict"] = "NOT_EVALUATED"
        emit(result)
        return outcome.launcher_exit
    passed, reason = verify_publication(expected, outcome.exit_code, result["status"])
    log(("PASS: " if passed else "REJECTED: ") + reason)
    result.update(verdict="PASS" if passed else "REJECTED", reason=reason,
                  launcher_exit=EXIT_OK if passed else EXIT_GATE_REJECTED,
                  classification="GATE_PASSED" if passed else "GATE_REJECTED")
    emit(result)
    return result["launcher_exit"]


REQUIRED_HEALTHY = ("minio", "iceberg-rest", "spark-master")
REQUIRED_RUNNING = ("spark-worker",)


def check_services(ps_rows: List[dict]) -> List[str]:
    by_service = {r.get("Service"): r for r in ps_rows}
    problems = []
    for service in REQUIRED_HEALTHY:
        row = by_service.get(service)
        if row is None or row.get("State") != "running" or row.get("Health") != "healthy":
            problems.append(f"{service} is not running and healthy: {row and (row.get('State'), row.get('Health'))}")
    for service in REQUIRED_RUNNING:
        row = by_service.get(service)
        if row is None or row.get("State") != "running":
            problems.append(f"{service} is not running")
    return problems


def check_spark_capacity(master: dict) -> List[str]:
    problems = []
    if master.get("status") != "ALIVE":
        problems.append(f"Spark master status {master.get('status')}")
    if int(master.get("aliveworkers", 0)) < 1:
        problems.append("no alive Spark worker")
    if int(master.get("cores", 0)) - int(master.get("coresused", 0)) < 1:
        problems.append(f"no free Spark core ({master.get('coresused')}/{master.get('cores')} used)")
    return problems


def parse_ps(text: str) -> List[dict]:
    text = text.strip()
    if not text:
        return []
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def cmd_check_infra(args, env, docker: Docker, flag: StopFlag) -> int:
    """Read-only: never starts, recreates or builds anything."""
    cfg = load_config(env)
    ctx = None
    try:
        ctx = load_context(env)
    except UsageError:
        pass
    proc = docker.run(compose_base(cfg) + ["ps", "--format", "json"], 60)
    problems = [] if proc.returncode == 0 else [f"docker compose ps failed: {proc.stderr.strip()[:300]}"]
    if proc.returncode == 0:
        problems += check_services(parse_ps(proc.stdout))
    try:
        problems += check_spark_capacity(fetch_master(cfg.spark_master_url))
    except (OSError, ValueError, urllib.error.URLError) as exc:
        problems.append(f"Spark master unreachable: {exc}")
    ok, notes = preflight(cfg, ctx, docker) if not problems else (True, [])
    for note in notes:
        log(note)
    status = EXIT_OK if not problems and ok else (EXIT_BLOCKED if not problems else EXIT_INFRA)
    for p in problems:
        log("NOT READY: " + p)
    emit({"job": "check-infra", "project": cfg.project, "problems": problems,
          "preflight_ok": ok, "notes": notes, "launcher_exit": status,
          "classification": "READY" if status == EXIT_OK else ("BLOCKED" if status == EXIT_BLOCKED else "NOT_READY")})
    return status


def cmd_reconcile(args, env, docker: Docker, flag: StopFlag) -> int:
    """Report Batch one-off containers; with --remove-exited, remove exited ones started by Airflow."""
    cfg = load_config(env)
    containers = [c for c in docker.oneoff_containers(cfg.project)
                  if _labels(c).get(COMPOSE_SERVICE_LABEL) in GUARDED_SERVICES]
    running = [c for c in containers if _running(c)]
    removed = []
    for c in containers:
        log(("RUNNING " if _running(c) else "exited  ") + describe_container(c))
        if args.remove_exited and not _running(c) and f"{LABEL}.airflow.dag_id" in _labels(c):
            if docker.remove(_name(c)):
                removed.append(_name(c))
    try:
        apps = batch_apps(fetch_master(cfg.spark_master_url))
    except (OSError, ValueError, urllib.error.URLError) as exc:
        apps = [f"unknown: {exc}"]
    emit({"job": "reconcile", "project": cfg.project, "running": [_name(c) for c in running],
          "removed": removed, "spark_batch_apps": apps,
          "launcher_exit": EXIT_OK if not running and not apps else EXIT_BLOCKED})
    return EXIT_OK if not running and not apps else EXIT_BLOCKED


def parse_args(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="citibike_job.py", description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("job")
    run.add_argument("--month")
    run.add_argument("--scenario")
    run.add_argument("--deadline-seconds", type=int, required=True)
    gate = sub.add_parser("gate")
    gate.add_argument("--deadline-seconds", type=int, required=True)
    sub.add_parser("check-infra")
    rec = sub.add_parser("reconcile")
    rec.add_argument("--remove-exited", action="store_true")
    args = parser.parse_args(argv)
    if hasattr(args, "deadline_seconds") and not 10 <= args.deadline_seconds <= 86400:
        parser.error("--deadline-seconds must be 10..86400")
    return args


COMMANDS = {"run": cmd_run, "gate": cmd_gate, "check-infra": cmd_check_infra, "reconcile": cmd_reconcile}


def main(argv: Optional[Sequence[str]] = None, env: Optional[Dict[str, str]] = None,
         docker: Optional[Docker] = None) -> int:
    try:
        args = parse_args(argv)
    except SystemExit as exc:  # argparse: usage error, never 2 (which could look like a job exit)
        return EXIT_USAGE if exc.code else EXIT_OK
    flag = StopFlag()
    _signal_stop(flag)
    try:
        return COMMANDS[args.command](args, dict(os.environ if env is None else env), docker or Docker(), flag)
    except UsageError as exc:
        log(f"refused: {exc}")
        emit({"job": getattr(args, "job", args.command), "launcher_exit": EXIT_USAGE,
              "classification": "INVALID_ARGUMENTS", "error": str(exc)})
        return EXIT_USAGE


if __name__ == "__main__":
    sys.exit(main())
