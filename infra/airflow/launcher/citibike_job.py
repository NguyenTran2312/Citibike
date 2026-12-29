#!/usr/bin/env python3
"""Citibike Airflow job launcher (INF-03, AIR-01). Design: docs/air01-job-launch.md.

Airflow tasks run this script through BashOperator (`exec python3 .../citibike_job.py ...`).
It starts one allowlisted Batch job as a one-off container of the Citibike Compose project:

    docker compose -p <project> --project-directory <repo> -f <files> --profile tools \
        run --no-deps -T --name <job id> --label org.citibike.airflow.*=... -e ... <service>

Guarantees:
  * no shell anywhere: argv lists only; job, month, project and Compose files are validated
    before any Docker call (exit 64);
  * single writer: refuses to start while another Batch one-off container (running or being
    created) or Batch Spark application is active (exit 65). Only a container left by an earlier
    attempt of the same Airflow task (same dag_id, run_id, task_id) is stopped automatically.
    Launches are serialized by a flock lock held from the preflight until the new container is
    seen running, so two launchers in the same scheduler container cannot both pass the check;
  * fail closed: Docker state is "running", "absent or stopped" or unknown (daemon error,
    timeout, malformed or partial output: DockerError). Unknown never counts as absent: it
    blocks a launch and never confirms a stop;
  * cancellation: SIGTERM (Airflow on_kill: mark failed, clear, execution_timeout) or the
    launcher's own deadline stops the container by name (`docker stop -t <grace>`) and then
    confirms that the container and its Spark application are gone (exit 67; 68 if either
    cannot be confirmed: the job may still run, and every later launch stays blocked until an
    operator or a healthy retry of the same task has made sure it is gone);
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
import importlib.util
import datetime as dt
import fcntl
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
# A container being created by `compose run` is not running yet but is about to: it blocks too.
STARTING_STATUSES = ("created",)
START_CONFIRM_SECONDS = 120   # longest wait for `compose run` to start the container
OPERATOR_ACTION = ("job {name} may still be running: Batch launches stay blocked while it runs. "
                   "Recovery: docs/air01-job-launch.md section 'Khôi phục khi STOP_UNCONFIRMED'.")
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
    Job("bronze-receipt", "spark-batch", "writer", month=True, parse="bronze-receipt",
        env=(("AIR02_RUNTIME_GUARD", "1"),),
        command=_spark_command("spark-batch", "/opt/project/airflow_jobs/air02_batch.py", "bronze")),
    Job("silver-bound", "spark-batch-silver", "writer", parse="silver-ok",
        env=(("AIR02_RUNTIME_GUARD", "1"),),
        command=_spark_command("spark-batch-silver", "/opt/project/airflow_jobs/air02_batch.py", "silver")),
    Job("gold-build", "dbt", "writer", parse="gold-build",
        command=("/app/infra/airflow/jobs/air02_gold.py",)),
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
    docker_timeout: int = 60        # any single docker CLI call, plus the grace for docker stop
    lock_path: str = "/tmp/citibike-job-launch.lock"
    lock_wait: int = 120            # longest wait for another launcher's preflight and start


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
        docker_timeout = int(env.get("CITIBIKE_DOCKER_TIMEOUT_SECONDS", "60"))
        lock_wait = int(env.get("CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS", "120"))
    except ValueError as exc:
        raise UsageError(f"invalid number: {exc}") from exc
    if not 1 <= grace <= 600 or not 1 <= confirm <= 600:
        raise UsageError("CITIBIKE_STOP_GRACE_SECONDS and CITIBIKE_SPARK_CONFIRM_SECONDS must be 1..600")
    if not 5 <= docker_timeout <= 600 or not 1 <= lock_wait <= 3600:
        raise UsageError("CITIBIKE_DOCKER_TIMEOUT_SECONDS must be 5..600, CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS 1..3600")
    url = env.get("CITIBIKE_SPARK_MASTER_URL", "http://spark-master:8080")
    if not re.match(r"\Ahttps?://[A-Za-z0-9.-]+(:\d+)?\Z", url):
        raise UsageError(f"invalid CITIBIKE_SPARK_MASTER_URL {url!r}")
    log_dir = env.get("CITIBIKE_LAUNCHER_LOG_DIR") or None
    if log_dir is not None and not os.path.isabs(log_dir):
        raise UsageError("CITIBIKE_LAUNCHER_LOG_DIR must be absolute")
    # Use the scheduler log volume so uncertainty survives container recreation.
    lock_path = env.get("CITIBIKE_LAUNCH_LOCK", os.path.join(log_dir or "/tmp", "citibike-job-launch.lock"))
    if not os.path.isabs(lock_path):
        raise UsageError("CITIBIKE_LAUNCH_LOCK must be absolute")
    return Config(repo, project, files, url, grace, confirm, env.get("CITIBIKE_ENABLE_TEST_JOBS") == "1", log_dir,
                  docker_timeout, lock_path, lock_wait)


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


def expected_publication(silver_result: dict, expected_bronze_id=None) -> dict:
    """What the gate must find: the run id and Bronze snapshot of this DAG run's Silver job."""
    if silver_result.get("job") not in ("silver", "silver-bound") or silver_result.get("classification") != "SUCCEEDED" \
            or silver_result.get("launcher_exit") != 0:
        raise UsageError("the silver task did not report a successful Silver run")
    silver = silver_result.get("silver")
    if not isinstance(silver, dict) or not SILVER_RUN_ID_RE.match(str(silver.get("run_id", ""))) \
            or not re.match(r"\A-?[0-9]+\Z", str(silver.get("bronze_snapshot_id", ""))):
        raise UsageError("the silver task result has no valid run_id / bronze_snapshot_id")
    if silver_result.get("job") == "silver-bound" and expected_bronze_id is None:
        raise UsageError("silver-bound requires its expected Bronze receipt snapshot")
    if expected_bronze_id is not None:
        try:
            contracts = _air02_support("air02_contracts")
            if contracts.snapshot_id(silver["bronze_snapshot_id"]) != contracts.snapshot_id(expected_bronze_id):
                raise UsageError("Silver did not consume the expected Bronze receipt snapshot")
        except ValueError as exc:
            raise UsageError(str(exc)) from exc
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


class DockerError(Exception):
    """Docker state could not be established (daemon error, timeout, malformed output).

    Never read as "no container": a preflight that meets it refuses to launch, a stop that
    meets it is unconfirmed (review F1/F2).
    """


# `docker inspect` names each missing container on stderr; this is the only proof of absence.
# (With the daemon unreachable it also exits 1 and still prints "[]" on stdout.)
NOT_FOUND_RE = re.compile(r"No such (?:container|object): (\S+)")
CONTAINER_ID_RE = re.compile(r"\A[0-9a-f]{64}\Z")


def _well_formed(container: object) -> bool:
    if not isinstance(container, dict):
        return False
    state, config = container.get("State"), container.get("Config")
    return (isinstance(container.get("Id"), str) and isinstance(container.get("Name"), str)
            and isinstance(state, dict) and isinstance(state.get("Running"), bool)
            and isinstance(state.get("Status"), str) and isinstance(config, dict)
            and isinstance(config.get("Labels") or {}, dict))


class Docker:
    def __init__(self, runner: Callable[[Sequence[str], float], subprocess.CompletedProcess] = _run,
                 timeout: int = 60):
        self.run = runner
        self.timeout = timeout

    def call(self, argv: Sequence[str], timeout: Optional[float] = None) -> subprocess.CompletedProcess:
        """Run a docker CLI command; transport failures (timeout, CLI not runnable) raise DockerError."""
        limit = timeout or self.timeout
        try:
            return self.run(list(argv), limit)
        except subprocess.TimeoutExpired as exc:
            raise DockerError(f"`{' '.join(argv[:2])}` timed out after {limit}s") from exc
        except (OSError, subprocess.SubprocessError) as exc:
            raise DockerError(f"`{' '.join(argv[:2])}` could not run: {exc}") from exc

    def inspect(self, refs: Sequence[str]) -> List[dict]:
        """Containers found; a ref is left out only when Docker says it does not exist."""
        if not refs:
            return []
        proc = self.call(["docker", "inspect", "--type", "container", *refs])
        try:
            data = json.loads(proc.stdout)
        except ValueError as exc:
            if proc.returncode != 0:
                raise DockerError(f"docker inspect exited {proc.returncode}: {proc.stderr.strip()[:300]}") from exc
            raise DockerError(f"docker inspect returned malformed output: {proc.stdout.strip()[:300]!r}") from exc
        if not isinstance(data, list) or not all(_well_formed(c) for c in data):
            raise DockerError("docker inspect returned incomplete container data")
        found = {c["Id"] for c in data} | {_name(c) for c in data}
        missing = [r for r in refs if r not in found]
        absent = set(NOT_FOUND_RE.findall(proc.stderr or ""))
        if proc.returncode == 0 and not missing:
            return data
        if proc.returncode != 0 and missing and all(r in absent for r in missing):
            return data
        raise DockerError(f"docker inspect exited {proc.returncode}: {(proc.stderr or '').strip()[:300]}")

    def container(self, name: str) -> Optional[dict]:
        """The container, or None when Docker confirms it does not exist; DockerError if unknown."""
        found = [c for c in self.inspect([name]) if _name(c) == name or c["Id"] == name]
        return found[0] if found else None

    def oneoff_containers(self, project: str) -> List[dict]:
        proc = self.call(["docker", "ps", "-a", "-q", "--no-trunc",
                          "--filter", f"label={COMPOSE_PROJECT_LABEL}={project}",
                          "--filter", f"label={COMPOSE_ONEOFF_LABEL}=True"])
        if proc.returncode != 0:
            raise DockerError(f"docker ps exited {proc.returncode}: {proc.stderr.strip()[:300]}")
        ids = proc.stdout.split()
        if not all(CONTAINER_ID_RE.match(i) for i in ids):
            raise DockerError(f"docker ps returned unexpected output: {proc.stdout.strip()[:300]!r}")
        return self.inspect(ids)

    def stop(self, name: str, grace: int) -> subprocess.CompletedProcess:
        """Never raises: a transport failure is returned as exit -1. Callers verify the state."""
        argv = ["docker", "stop", "-t", str(grace), name]
        try:
            return self.call(argv, grace + self.timeout)
        except DockerError as exc:
            return subprocess.CompletedProcess(argv, -1, "", str(exc))

    def remove(self, name: str) -> bool:
        try:
            return self.call(["docker", "rm", name]).returncode == 0
        except DockerError:
            return False

    def logs_tail(self, name: str, lines: int = 40) -> str:
        try:
            proc = self.call(["docker", "logs", "--tail", str(lines), name])
        except DockerError as exc:
            return f"(no logs: {exc})"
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


def _starting(container: dict) -> bool:
    return (container.get("State") or {}).get("Status") in STARTING_STATUSES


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
    block: List[dict]       # any other running or starting Batch container: refuse
    leftovers: List[dict]   # prior exited/created attempts: require confirmed removal before replacement
    foreign_exited: List[dict]


def plan_preflight(containers: Iterable[dict], ctx: Optional[TaskContext]) -> PreflightPlan:
    plan = PreflightPlan([], [], [], [])
    for c in containers:
        if _labels(c).get(COMPOSE_SERVICE_LABEL) not in GUARDED_SERVICES:
            continue
        own = ctx is not None and same_task(c, ctx)
        if _running(c):
            (plan.reap if own else plan.block).append(c)
        elif _starting(c) and not own:
            plan.block.append(c)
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
        except Exception as exc:  # unknown Spark state is never "idle"
            last = f"Spark master unreachable at {cfg.spark_master_url}: {exc}"
        if time.monotonic() >= deadline:
            return False, last
        time.sleep(2)


def preflight(cfg: Config, ctx: Optional[TaskContext], docker: Docker,
              fetch: Callable[[str], dict] = fetch_master) -> Tuple[bool, List[str]]:
    """(ok, notes). Stops only containers of earlier attempts of the same task."""
    notes: List[str] = []
    issue = pending_start_issue(cfg)
    if issue:
        return False, [issue]
    try:
        plan = plan_preflight(docker.oneoff_containers(cfg.project), ctx)
    except DockerError as exc:
        return False, [f"Batch container state unknown, refusing to launch: {exc}"]
    if plan.block:
        return False, ["another Batch job is running: " + describe_container(c) for c in plan.block]
    for c in plan.reap:
        name = _name(c)
        log(f"stopping a container left by an earlier attempt of this task: {describe_container(c)}")
        stopped = docker.stop(name, cfg.stop_grace)
        if stopped.returncode != 0:
            notes.append(f"docker stop {name}: {stopped.stderr.strip()[:300]}")
        try:
            after = docker.container(name)
        except DockerError as exc:
            return False, notes + [f"cannot confirm that the earlier attempt's container {name} stopped: {exc}"]
        if after is not None and _running(after):
            return False, notes + [f"could not stop the earlier attempt's container {name}"]
        plan.leftovers.append(after or c)
        notes.append(f"stopped earlier attempt {name}")
    for c in plan.leftovers:
        name = _name(c)
        state = c.get("State") or {}
        log(f"earlier attempt {name} exited {state.get('ExitCode')} at {state.get('FinishedAt')}; last log lines:")
        OUT.write(docker.logs_tail(name) + "\n")
        # A created attempt can start after inspection. Only successful removal
        # proves it cannot become a writer; failure/timeout must block the retry.
        if not docker.remove(name):
            return False, notes + [f"cannot confirm removal of earlier attempt {name}; refusing replacement"]
        notes.append(f"removed earlier attempt {name} (exit {state.get('ExitCode')})")
    for c in plan.foreign_exited:
        notes.append("exited Airflow container kept for inspection: " + describe_container(c))
    idle, why = wait_spark_idle(cfg, fetch, cfg.spark_confirm_seconds if plan.reap else 0)
    if not idle:
        return False, notes + [why]
    return True, notes


class LaunchLock:
    """Serializes preflight and container start across launcher processes (review F3).

    flock on a file of the scheduler container: every Airflow task of the LocalExecutor runs
    there. The kernel releases it when the holder exits, killed or not, so there is no stale
    owner to clean up. os.open descriptors are not inherited: the Compose client never holds it.
    """

    def __init__(self, path: str) -> None:
        self.path = path
        self.fd: Optional[int] = None

    def acquire(self, timeout: float, flag: "StopFlag") -> bool:
        os.makedirs(os.path.dirname(self.path) or "/", exist_ok=True)
        fd = os.open(self.path, os.O_RDONLY | os.O_CREAT, 0o644)
        end = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.fd = fd
                return True
            except BlockingIOError:
                pass
            if flag.reason or time.monotonic() >= end:
                os.close(fd)
                return False
            time.sleep(0.2)

    def release(self) -> None:
        if self.fd is not None:
            fd, self.fd = self.fd, None
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _docker_start_time(value: object) -> Optional[dt.datetime]:
    """Strict RFC3339/RFC3339Nano timestamp; reject malformed dates and Docker zero time."""
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
                         r"(?:\.([0-9]{1,9}))?(Z|[+-][0-9]{2}:[0-9]{2})", value)
    if match is None:
        return None
    base, fraction, zone = match.groups()
    if zone != "Z" and (int(zone[1:3]) > 23 or int(zone[4:6]) > 59):
        return None
    text = base + ("." + fraction[:6] if fraction else "") + ("+00:00" if zone == "Z" else zone)
    try:
        started = dt.datetime.fromisoformat(text).astimezone(dt.timezone.utc)
    except (ValueError, OverflowError):
        return None
    return None if started == dt.datetime.min.replace(tzinfo=dt.timezone.utc) else started


def _has_started(container: dict) -> bool:
    state = container.get("State") or {}
    return _running(container) or (state.get("Status") in ("exited", "dead")
                                   and _docker_start_time(state.get("StartedAt")) is not None)


class StartIntent:
    """Persist unresolved dispatch before Popen; absence/PID death never proves quiescence."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.path = cfg.lock_path + ".pending"

    def read(self) -> Optional[dict]:
        try:
            with open(self.path, encoding="utf-8") as stream:
                raw = stream.read(8193)
        except FileNotFoundError:
            return None
        except (OSError, UnicodeError) as exc:
            raise DockerError(f"cannot read unconfirmed start record {self.path}: {exc}") from exc
        try:
            data = json.loads(raw)
            if (len(raw) > 8192 or not isinstance(data, dict) or type(data.get("version")) is not int
                    or data["version"] != 1 or data.get("project") != self.cfg.project
                    or data.get("service") not in GUARDED_SERVICES):
                raise ValueError("invalid record header")
            c = data["context"]
            if (not isinstance(c, dict) or set(c) != {"dag_id", "run_id", "task_id", "try_number"}
                    or type(c["try_number"]) is not int or c["try_number"] < 1
                    or not all(isinstance(c[k], str) for k in ("dag_id", "run_id", "task_id"))):
                raise ValueError("invalid task identity")
            if data["job_id"] != container_name(TaskContext(**c)):
                raise ValueError("job identity mismatch")
            return data
        except (ValueError, KeyError, TypeError) as exc:
            raise DockerError(f"invalid unconfirmed start record {self.path}: {exc}") from exc

    def pending(self) -> bool:
        return self.read() is not None

    def create(self, ctx: TaskContext, job: Job) -> None:
        data = {"version": 1, "project": self.cfg.project, "job_id": container_name(ctx),
                "service": job.service, "context": dataclasses.asdict(ctx)}
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        self._sync_directory()

    def _sync_directory(self) -> None:
        fd = os.open(os.path.dirname(self.path), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def clear(self) -> None:
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            return
        self._sync_directory()

    def observe(self, container: Optional[dict]) -> bool:
        data = self.read()
        if data is None:
            return True
        if container is None or not _has_started(container):
            return False
        labels = _labels(container)
        expected = {COMPOSE_PROJECT_LABEL: data["project"], COMPOSE_SERVICE_LABEL: data["service"]}
        expected.update({f"{LABEL}.airflow.{k}": str(v) for k, v in data["context"].items()})
        if _name(container) != data["job_id"] or any(labels.get(k) != v for k, v in expected.items()):
            return False
        self.clear()
        return True

    def resolve(self, docker: Docker) -> bool:
        data = self.read()
        return data is None or self.observe(docker.container(data["job_id"]))


def pending_start_issue(cfg: Config) -> Optional[str]:
    """Read-only status; corrupt/unreadable evidence blocks instead of resetting it."""
    intent = StartIntent(cfg)
    try:
        data = intent.read()
    except DockerError as exc:
        return str(exc)
    if data is None:
        return None
    return (f"unconfirmed start {data['job_id']} recorded in {intent.path}; refusing launch until "
            "the exact owned container is witnessed started or operator establishes daemon quiescence; "
            "absence, elapsed time and a dead Compose client are not clearance")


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
    """Stop the container by name, end the Compose client, confirm container and Spark app are gone.

    Never raises. True only when Docker confirms the container is not running (or does not
    exist) and the Spark master lists no Batch application; unknown state is False.
    """
    notes: List[str] = []
    try:
        log(f"docker stop -t {cfg.stop_grace} {name}")
        stopped = docker.stop(name, cfg.stop_grace)
        if stopped.returncode != 0:
            # Not created yet (Compose still starting it), already gone, or Docker failing:
            # end the client, look again.
            notes.append(f"docker stop: {stopped.stderr.strip()[:300]}")
            _end_process(proc, 10)
            time.sleep(2)
            try:
                if docker.container(name) is not None:
                    again = docker.stop(name, cfg.stop_grace)
                    if again.returncode != 0:
                        notes.append(f"docker stop (again): {again.stderr.strip()[:300]}")
            except DockerError as exc:
                notes.append(f"cannot inspect {name}: {exc}")
        _end_process(proc, 30)
        try:
            after = docker.container(name)
        except DockerError as exc:
            return False, notes + [f"container {name} state unknown: {exc}"]
        if after is not None and _running(after):
            return False, notes + [f"container {name} is still running"]
        idle, why = wait_spark_idle(cfg, fetch, cfg.spark_confirm_seconds)
        return idle, notes + [why]
    except Exception as exc:  # never escape a cancellation (review F2)
        return False, notes + [f"stop failed: {exc!r}"]


def _end_process(proc: subprocess.Popen, seconds: float) -> None:
    try:
        proc.wait(timeout=seconds)
        return
    except subprocess.TimeoutExpired:
        pass
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(proc.pid, sig)
        except (ProcessLookupError, PermissionError):
            return
        try:
            proc.wait(timeout=10)
            return
        except subprocess.TimeoutExpired:
            continue


def _await_start(docker: Docker, name: str, proc: subprocess.Popen, flag: StopFlag,
                 seconds: float, intent: Optional[StartIntent] = None) -> Optional[str]:
    """Wait for a witnessed owned start; client exit alone does not establish quiescence."""
    end = time.monotonic() + seconds
    last = ""
    while True:
        try:
            c = docker.container(name)
            if c is not None and _has_started(c):
                if intent is None or intent.observe(c):
                    return None
                return f"container {name} does not match the pending launch identity"
        except DockerError as exc:
            last = f": {exc}"
        if flag.reason:
            return f"container {name} start not confirmed before {flag.reason}{last}"
        if proc.poll() is not None:
            return f"Compose client exited before container {name} start was confirmed{last}"
        if time.monotonic() >= end:
            return f"container {name} not confirmed started after {int(seconds)}s{last}"
        time.sleep(0.2)


STOP_KINDS = {"timeout": "TIMEOUT_STOPPED", "cancelled": "CANCELLED_STOPPED",
              "start-unconfirmed": "START_UNCONFIRMED_STOPPED", "error": "LAUNCHER_ERROR_STOPPED",
              "client-lost": "CLIENT_LOST_STOPPED"}


def _stop_outcome(cfg: Config, docker: Docker, name: str, proc: subprocess.Popen, pump: threading.Thread,
                  fetch: Callable[[str], dict], reason: str, lines: List[str], notes: List[str],
                  intent: Optional[StartIntent] = None) -> Outcome:
    confirmed, stop_notes = stop_job(cfg, docker, name, proc, fetch)
    # At most one extra stop attempt after a contradictory late observation. Each Docker call
    # is bounded; reserve the full stop+inspect+Spark allowance before attempting that recovery.
    deadline = time.monotonic() + cfg.stop_grace + 3 * cfg.docker_timeout + cfg.spark_confirm_seconds + 10
    pump.join(timeout=10)
    notes = notes + stop_notes
    exit_code, container = None, None
    try:
        container = docker.container(name)
        if container is not None and (_running(container) or _starting(container)):
            confirmed = False
            notes.append("latest container observation contradicts stop confirmation")
            reserve = cfg.stop_grace + 2 * cfg.docker_timeout + cfg.spark_confirm_seconds + 10
            if deadline - time.monotonic() >= reserve:
                stopped = docker.stop(name, cfg.stop_grace)
                if stopped.returncode != 0:
                    notes.append(f"late container stop failed: {stopped.stderr.strip()[:300]}")
                container = docker.container(name)
                if container is None or not (_running(container) or _starting(container)):
                    confirmed, why = wait_spark_idle(cfg, fetch, cfg.spark_confirm_seconds)
                    notes.append(why)
            else:
                notes.append("insufficient recovery budget for another stop confirmation")
        if confirmed and container is not None:
            if not docker.remove(name):
                notes.append("container removal failed; rechecking Docker and Spark state")
                container = docker.container(name)
                confirmed = container is None or not (_running(container) or _starting(container))
                if confirmed:
                    confirmed, why = wait_spark_idle(cfg, fetch, cfg.spark_confirm_seconds)
                    notes.append(why)
        exit_code = (container.get("State") or {}).get("ExitCode") if container else None
    except DockerError as exc:
        confirmed = False
        notes.append(f"latest container state unknown: {exc}")
        container = None
    if intent is not None:
        try:
            if not intent.observe(container):
                confirmed = False
                notes.append(pending_start_issue(cfg) or "unconfirmed start evidence remains")
        except (DockerError, OSError) as exc:
            confirmed = False
            notes.append(f"cannot clear unconfirmed start evidence: {exc}")
    if not confirmed:
        notes.append(OPERATOR_ACTION.format(name=name))
        for note in notes:
            log(note)
        return Outcome(EXIT_STOP_UNCONFIRMED, "STOP_UNCONFIRMED", exit_code, lines, notes)
    return Outcome(EXIT_STOPPED, STOP_KINDS.get(reason, "STOPPED"), exit_code, lines, notes)


def run_job(cfg: Config, ctx: TaskContext, job: Job, month: Optional[str], scenario: Optional[str],
            deadline_seconds: int, docker: Docker, flag: StopFlag,
            fetch: Callable[[str], dict] = fetch_master,
            before_dispatch: Optional[Callable[[], Tuple[bool, List[str]]]] = None) -> Outcome:
    name = container_name(ctx)
    OUT.open_file(cfg.log_dir, name)
    lock = LaunchLock(cfg.lock_path)
    try:
        locked = lock.acquire(cfg.lock_wait, flag)
    except OSError as exc:
        return Outcome(EXIT_BLOCKED, "BLOCKED", notes=[f"cannot open the launch lock {cfg.lock_path}: {exc}"])
    if not locked:
        if flag.reason:
            return Outcome(EXIT_STOPPED, "CANCELLED_BEFORE_LAUNCH", notes=["cancelled while waiting for the launch lock"])
        note = f"another job launch held {cfg.lock_path} for {cfg.lock_wait}s"
        log(note)
        return Outcome(EXIT_BLOCKED, "BLOCKED", notes=[note])
    try:
        try:
            if not StartIntent(cfg).resolve(docker):
                return Outcome(EXIT_BLOCKED, "BLOCKED", notes=[pending_start_issue(cfg) or "unconfirmed start"])
        except (DockerError, OSError) as exc:
            return Outcome(EXIT_BLOCKED, "BLOCKED", notes=[f"unconfirmed start cannot be resolved: {exc}"])
        ok, notes = preflight(cfg, ctx, docker, fetch)
        for note in notes:
            log(note)
        if not ok:
            return Outcome(EXIT_BLOCKED, "BLOCKED", notes=notes)
        if flag.reason:
            return Outcome(EXIT_STOPPED, "CANCELLED_BEFORE_LAUNCH", notes=notes)
        # RD1: retain the existing exclusion across opt-in read-only admission.
        if before_dispatch is not None:
            try:
                ready, admission_notes = before_dispatch()
                if type(ready) is not bool or not isinstance(admission_notes, list):
                    raise ValueError("admission callback returned an invalid verdict")
                notes.extend(str(note) for note in admission_notes)
            except Exception as exc:
                return Outcome(EXIT_BLOCKED, "BLOCKED", notes=notes + [f"resource admission unavailable: {exc}"])
            if not ready:
                return Outcome(EXIT_BLOCKED, "BLOCKED", notes=notes)
            if flag.reason:
                return Outcome(EXIT_STOPPED, "CANCELLED_BEFORE_LAUNCH", notes=notes)
        guard = getattr(before_dispatch, "dispatch_guard", None)
        if guard is not None:
            return _launch(cfg, ctx, job, name, month, scenario, deadline_seconds, docker, flag,
                           fetch, notes, lock, dispatch_guard=guard)
        return _launch(cfg, ctx, job, name, month, scenario, deadline_seconds, docker, flag, fetch, notes, lock)
    finally:
        lock.release()


def _launch(cfg: Config, ctx: TaskContext, job: Job, name: str, month: Optional[str], scenario: Optional[str],
            deadline_seconds: int, docker: Docker, flag: StopFlag, fetch: Callable[[str], dict],
            notes: List[str], lock: LaunchLock,
            dispatch_guard: Optional[Callable[[], bool]] = None) -> Outcome:
    argv = build_run_argv(cfg, job, ctx, name, month, scenario)
    log(f"job {job.name}: container {name}, deadline {deadline_seconds}s")
    log("argv: " + json.dumps(argv))
    lines: List[str] = []
    if dispatch_guard is not None:
        try:
            if dispatch_guard() is not True:
                raise ValueError("resource dispatch guard did not pass")
        except Exception as exc:
            return Outcome(EXIT_BLOCKED, "BLOCKED", notes=notes + [f"resource admission expired: {exc}"])
        if flag.reason:
            return Outcome(EXIT_STOPPED, "CANCELLED_BEFORE_LAUNCH", notes=notes)
    intent = StartIntent(cfg)
    try:
        intent.create(ctx, job)
    except OSError as exc:
        return Outcome(EXIT_BLOCKED, "BLOCKED", notes=notes + [f"cannot record launch intent: {exc}"])
    if dispatch_guard is not None:
        try:
            if flag.reason or dispatch_guard() is not True:
                raise ValueError("cancelled or resource admission expired during intent persistence")
        except Exception as exc:
            # This exact intent was created under our lock; no Compose child exists yet.
            try:
                intent.clear()
            except OSError as cleanup:
                notes.append(f"cannot clear unused launch intent: {cleanup}")
            code = EXIT_STOPPED if flag.reason else EXIT_BLOCKED
            kind = "CANCELLED_BEFORE_LAUNCH" if flag.reason else "BLOCKED"
            return Outcome(code, kind, notes=notes + [f"not dispatched: {exc}"])
    end = time.monotonic() + deadline_seconds
    # Own session: Airflow's killpg on the task's process group reaches only this launcher,
    # which then stops the container itself; the Compose client is never signalled blindly.
    try:
        proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                bufsize=1, start_new_session=True)
    except OSError as exc:
        # No Compose child existed, so it could not dispatch a create/start request.
        try:
            intent.clear()
        except OSError as cleanup:
            notes.append(f"cannot clear unused launch intent: {cleanup}")
        return Outcome(EXIT_LAUNCH_FAILED, "LAUNCH_FAILED", None, lines, notes + [f"cannot run docker compose: {exc}"])
    pump = threading.Thread(target=_pump, args=(proc.stdout, lines), daemon=True)
    pump.start()
    try:
        why = _await_start(docker, name, proc, flag, min(START_CONFIRM_SECONDS, deadline_seconds), intent)
        if why:
            log(why)
            notes.append(why)
            flag.set("start-unconfirmed")
        if not why and not flag.reason:
            lock.release()  # exact owned start witnessed; other preflights now see the job
        # Otherwise keep exclusion through cleanup. Unresolved intent survives lock release.
        while proc.poll() is None and flag.reason is None:
            if time.monotonic() >= end:
                flag.set("timeout")
                log(f"deadline of {deadline_seconds}s reached")
                break
            time.sleep(0.5)
    except Exception as exc:  # whatever happens, the job is stopped or reported unconfirmed
        log(f"launcher error while the job runs: {exc!r}")
        notes.append(f"launcher error: {exc!r}")
        flag.set("error")
    if flag.reason:
        return _stop_outcome(cfg, docker, name, proc, pump, fetch, flag.reason, lines, notes, intent)
    pump.join(timeout=30)
    try:
        container = _settled(docker, name)
    except DockerError as exc:
        notes += [f"Compose exited {proc.returncode} but container {name} state is unknown: {exc}",
                  OPERATOR_ACTION.format(name=name)]
        for note in notes[-2:]:
            log(note)
        return Outcome(EXIT_STOP_UNCONFIRMED, "STATE_UNKNOWN", None, lines, notes)
    if container is None:
        return Outcome(EXIT_LAUNCH_FAILED, "LAUNCH_FAILED", None, lines,
                       notes + [f"Compose exited {proc.returncode}; container {name} was never created"])
    if _starting(container):
        docker.remove(name)
        return Outcome(EXIT_LAUNCH_FAILED, "LAUNCH_FAILED", None, lines,
                       notes + [f"Compose exited {proc.returncode}; container {name} was created but never started"])
    if _running(container):  # the client died but the job did not: treat as a stop
        notes.append("Compose client exited while the container was running")
        return _stop_outcome(cfg, docker, name, proc, pump, fetch, "client-lost", lines, notes)
    state = container.get("State") or {}
    exit_code = int(state.get("ExitCode", -1))
    if not docker.remove(name):
        notes.append(f"could not remove container {name}")
    if exit_code != 0:
        return Outcome(exit_code if 0 < exit_code < 256 else 1, "FAILED", exit_code, lines, notes)
    return Outcome(EXIT_OK, "SUCCEEDED", 0, lines, notes)


def _settled(docker: Docker, name: str, attempts: int = 3) -> Optional[dict]:
    """Final container state; a transient Docker error is retried before it counts as unknown."""
    for attempt in range(attempts):
        try:
            return docker.container(name)
        except DockerError:
            if attempt == attempts - 1:
                raise
            time.sleep(2)
    return None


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
    elif job.parse == "gold-build":
        try:
            result["gold"] = _air02_support("air02_contracts").parse_gold_receipt(
                outcome.lines, dict(job.env)["AIR02_EXECUTION_ID"])
        except (ValueError, KeyError):
            result["gold"] = None
    elif job.parse == "bronze-receipt":
        try:
            result["bronze"] = _air02_support("air02_contracts").parse_bronze_receipt(
                outcome.lines, container_name(ctx), month, dict(job.env)["AIR02_EXECUTION_ID"])
        except (ValueError, KeyError):
            result["bronze"] = None
    return result


def _air02_support(name):
    """Lazy fixed sibling modules; no AIR-02 dependency on the legacy path."""
    if name not in ("air02_contracts", "air02_resources", "air02_trino", "air02_launch", "air02_docker", "air02_spark_reader"):
        raise UsageError("unknown AIR-02 support module")
    key = "_citibike_" + name
    if key not in sys.modules:
        spec = importlib.util.spec_from_file_location(key, os.path.join(os.path.dirname(__file__), name + ".py"))
        module = importlib.util.module_from_spec(spec)
        sys.modules[key] = module
        try:
            spec.loader.exec_module(module)
        except Exception:
            sys.modules.pop(key, None)
            raise
    return sys.modules[key]


def prepare_air02_job(job, expected_bronze_id, execution_id):
    try:
        return _air02_support("air02_launch").prepare_job(job, expected_bronze_id, execution_id, _air02_support)
    except ValueError as exc:
        raise UsageError(str(exc)) from exc


def _resource_admission(cfg, ctx, env, month):
    if env.get("AIR02_RESOURCE_REQUIRED", "0") == "0":
        return None, {}
    try:
        return _air02_support("air02_launch").resource_admission(cfg, ctx, env, month, _air02_support)
    except ValueError as exc:
        raise UsageError(str(exc)) from exc


# --- commands --------------------------------------------------------------------------

def _air02_execution(docker):
    # Existing Docker/fetch seams; accepted safety routines stay untouched.
    observed = _air02_support("air02_docker").wrap(sys.modules[__name__], docker)
    reader = _air02_support("air02_spark_reader").bounded_fetch
    return observed, reader


def cmd_run(args, env, docker: Docker, flag: StopFlag) -> int:
    cfg, ctx = load_config(env), load_context(env)
    job = resolve_job(cfg, args.job, args.month, args.scenario)
    expected_id = getattr(args, "expected_bronze_snapshot_id", None)
    if job.name in ("bronze-receipt", "silver-bound"):
        job = prepare_air02_job(job, expected_id, env.get("AIR02_EXECUTION_ID"))
        if job.name == "bronze-receipt":
            try:
                _air02_support("air02_contracts").validate_run_conf({"month": args.month}, ctx.dag_id, ctx.run_id)
            except ValueError as exc:
                raise UsageError(str(exc)) from exc
    elif job.name == "gold-build":
        if (expected_id is not None or env.get("AIR02_RESOURCE_REQUIRED") != "1"
                or ctx.task_id != "dbt_gold_and_quality" or ctx.dag_id != "citibike_batch_pipeline"):
            raise UsageError("Gold requires AIR-02 resource admission and current lineage")
        contracts = _air02_support("air02_contracts")
        token = contracts.validate_execution_id(env.get("AIR02_EXECUTION_ID"))
        keys = ("AIR02_GOLD_INPUT", "AIR02_PUBLICATION_RESULT", "AIR02_BRONZE_RECEIPT")
        extra = [("AIR02_EXECUTION_ID", token)]
        for key in keys:
            text = env.get(key, "")
            if not text or len(text.encode("utf-8")) > contracts.MAX_BYTES:
                raise UsageError("missing or oversized Gold input: " + key)
            extra.append((key, text))
        job = dataclasses.replace(job, env=job.env + tuple(extra))
    elif expected_id is not None:
        raise UsageError("expected Bronze snapshot only belongs to silver-bound or gate")
    admission, proof = _resource_admission(cfg, ctx, env, args.month)
    started = _now()
    if admission is None:
        outcome = run_job(cfg, ctx, job, args.month, args.scenario, args.deadline_seconds, docker, flag)
    else:
        observed, reader = _air02_execution(docker)
        outcome = run_job(cfg, ctx, job, args.month, args.scenario, args.deadline_seconds, observed, flag,
                          fetch=reader, before_dispatch=admission)
    result = outcome_result(cfg, job, ctx, args.month, outcome, started)
    if proof:
        result["air02_admission"] = proof
    if job.parse == "bronze-receipt" and outcome.launcher_exit == EXIT_OK and result["bronze"] is None:
        result.update(launcher_exit=EXIT_CONTRACT, classification="CONTRACT_VIOLATION")
    if job.parse == "gold-build" and outcome.launcher_exit == EXIT_OK and result["gold"] is None:
        result.update(launcher_exit=EXIT_CONTRACT, classification="CONTRACT_VIOLATION")
    if job.parse == "silver-ok" and outcome.launcher_exit == EXIT_OK and result["silver"] is None:
        log("Silver exited 0 without a valid `OK: {...}` line (run_id, bronze_snapshot_id)")
        result.update(launcher_exit=EXIT_CONTRACT, classification="CONTRACT_VIOLATION")
    emit(result)
    return result["launcher_exit"]


def cmd_gate(args, env, docker: Docker, flag: StopFlag) -> int:
    cfg, ctx = load_config(env), load_context(env)
    expected = expected_publication(parse_result_line(env.get("CITIBIKE_SILVER_RESULT", "")),
                                    getattr(args, "expected_bronze_snapshot_id", None))
    log(f"expecting Silver run {expected['run_id']} on Bronze snapshot {expected['bronze_snapshot_id']}")
    job = JOBS["silver-status"]
    started = _now()
    admission, proof = _resource_admission(cfg, ctx, env, None)
    if admission is None:
        outcome = run_job(cfg, ctx, job, None, None, args.deadline_seconds, docker, flag)
    else:
        observed, reader = _air02_execution(docker)
        outcome = run_job(cfg, ctx, job, None, None, args.deadline_seconds, observed, flag,
                          fetch=reader, before_dispatch=admission)
    result = outcome_result(cfg, job, ctx, None, outcome, started)
    if proof:
        result["air02_admission"] = proof
    result.update(job="gate", expected=expected)
    if outcome.classification not in ("SUCCEEDED", "FAILED"):  # the status command did not complete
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


def cmd_check_infra(args, env, docker: Docker, flag: StopFlag, *, fetch=None) -> int:
    """Read-only: never starts, recreates or builds anything."""
    cfg = load_config(env)
    ctx = None
    try:
        ctx = load_context(env)
    except UsageError:
        pass
    try:
        proc = docker.call(compose_base(cfg) + ["ps", "--format", "json"])
        problems = [] if proc.returncode == 0 else [f"docker compose ps failed: {proc.stderr.strip()[:300]}"]
        if proc.returncode == 0:
            problems += check_services(parse_ps(proc.stdout))
    except (DockerError, ValueError) as exc:
        problems = [f"docker compose ps failed: {exc}"]
    try:
        problems += check_spark_capacity((fetch or fetch_master)(cfg.spark_master_url))
    except Exception as exc:
        problems.append(f"Spark master unreachable: {exc}")
    if problems:
        ok, notes = True, []
    elif fetch is None:
        ok, notes = preflight(cfg, ctx, docker)
    else:
        ok, notes = preflight(cfg, ctx, docker, fetch)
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
    """Report Batch one-off containers; with --remove-exited, remove stopped ones started by Airflow.

    Exit 0 only when Docker and the Spark master both confirm that no Batch job is active.
    """
    cfg = load_config(env)
    containers = [c for c in docker.oneoff_containers(cfg.project)   # DockerError: see main()
                  if _labels(c).get(COMPOSE_SERVICE_LABEL) in GUARDED_SERVICES]
    running = [c for c in containers if _running(c) or _starting(c)]
    removed = []
    for c in containers:
        log(("RUNNING " if _running(c) else "CREATED " if _starting(c) else "exited  ") + describe_container(c))
        if args.remove_exited and not _running(c) and f"{LABEL}.airflow.dag_id" in _labels(c):
            if docker.remove(_name(c)):
                removed.append(_name(c))
    try:
        apps = batch_apps(fetch_master(cfg.spark_master_url))
    except Exception as exc:
        apps = [f"unknown: {exc}"]
    issue = pending_start_issue(cfg)
    if issue:
        log(issue)
    code = EXIT_OK if not running and not apps and issue is None else EXIT_BLOCKED
    emit({"job": "reconcile", "project": cfg.project, "running": [_name(c) for c in running],
          "removed": removed, "spark_batch_apps": apps, "pending_start": issue,
          "launcher_exit": code})
    return code


def parse_args(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="citibike_job.py", description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("job")
    run.add_argument("--month")
    run.add_argument("--expected-bronze-snapshot-id")
    run.add_argument("--scenario")
    run.add_argument("--deadline-seconds", type=int, required=True)
    gate = sub.add_parser("gate")
    gate.add_argument("--deadline-seconds", type=int, required=True)
    gate.add_argument("--expected-bronze-snapshot-id")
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
    job_name = getattr(args, "job", args.command)
    try:
        values = dict(os.environ if env is None else env)
        if docker is None:
            docker = Docker(timeout=load_config(values, check_paths=False).docker_timeout)
        return COMMANDS[args.command](args, values, docker, flag)
    except UsageError as exc:
        log(f"refused: {exc}")
        emit({"job": job_name, "launcher_exit": EXIT_USAGE,
              "classification": "INVALID_ARGUMENTS", "error": str(exc)})
        return EXIT_USAGE
    except DockerError as exc:   # reconcile, or anything else that never reached a job
        log(f"Docker state unknown: {exc}")
        emit({"job": job_name, "launcher_exit": EXIT_BLOCKED, "classification": "DOCKER_STATE_UNKNOWN",
              "error": str(exc)})
        return EXIT_BLOCKED
    except Exception as exc:  # never a bare traceback: run/gate may have started a job
        log(f"launcher error: {exc!r}")
        code = EXIT_STOP_UNCONFIRMED if args.command in ("run", "gate") else EXIT_INFRA
        emit({"job": job_name, "launcher_exit": code, "classification": "LAUNCHER_ERROR", "error": repr(exc)})
        return code


if __name__ == "__main__":
    sys.exit(main())
