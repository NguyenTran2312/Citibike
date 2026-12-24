#!/usr/bin/env python3
"""AIR-01 launcher lifecycle under Docker faults and concurrent launches (review F1, F2, F3).

    python3 tests/integration/air01_lifecycle_faults.py --launcher infra/airflow/launcher/citibike_job.py \
        --project citibike-air01f-itest --out <dir>

Real containers (service air01-probe of tests/integration/air01.compose.yml) on an isolated
Compose project ending in -itest; nothing else is created, and only containers and networks of
that project are removed. What is real and what is injected:

  * containers, `docker compose run`, `docker stop`, the launcher processes and the flock lock
    are real;
  * Docker faults (daemon errors, timeouts, malformed or partial `docker inspect` output) are
    injected in a wrapper around the launcher's Docker runner, while the real container keeps
    running; the shared Docker daemon is never interrupted (for a real daemon outage see
    tests/integration/air01_daemon_faults.sh);
  * the Spark master is a local HTTP stub that always reports no application (C12 delays it to
    widen the preflight window); Spark lifecycle is covered by air01_launcher_e2e.sh E6c.

Every check asserts the safety property, not a particular code path. Run it with
--launcher pointing at an older launcher to reproduce the defects (RED); exit 1 if any check fails.
"""
import argparse
import http.server
import importlib.util
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
COMPOSE_FILES = "docker-compose.yml,infra/airflow/compose.launcher.yml,tests/integration/air01.compose.yml"
DAEMON_DOWN = "Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?"

parser = argparse.ArgumentParser()
parser.add_argument("--launcher", required=True)
parser.add_argument("--project", default="citibike-air01f-itest")
parser.add_argument("--out", required=True)
args = parser.parse_args()
if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*-itest", args.project):
    sys.exit("refusing: --project must end in -itest")
LAUNCHER = os.path.abspath(args.launcher)
os.makedirs(args.out, exist_ok=True)
SCRATCH = tempfile.mkdtemp(prefix="air01-faults-")
os.environ.setdefault("BAT_FIXTURE_DIR", SCRATCH)   # required by air01.compose.yml, unused here

spec = importlib.util.spec_from_file_location("citibike_job", LAUNCHER)
j = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = j
spec.loader.exec_module(j)
HAS_LOCK = hasattr(j, "LaunchLock")


# --- Spark master stub -----------------------------------------------------------------
class Stub(http.server.BaseHTTPRequestHandler):
    delay = 0.0

    def do_GET(self):  # noqa: N802
        time.sleep(Stub.delay)
        body = json.dumps({"activeapps": [], "status": "ALIVE"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


stub = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Stub)
threading.Thread(target=stub.serve_forever, daemon=True).start()
STUB_URL = f"http://127.0.0.1:{stub.server_address[1]}"

ENV = {"CITIBIKE_HOST_REPO": ROOT, "CITIBIKE_COMPOSE_PROJECT": args.project,
       "CITIBIKE_COMPOSE_FILES": COMPOSE_FILES, "CITIBIKE_ENABLE_TEST_JOBS": "1",
       "CITIBIKE_STOP_GRACE_SECONDS": "2", "CITIBIKE_SPARK_CONFIRM_SECONDS": "1",
       "CITIBIKE_SPARK_MASTER_URL": STUB_URL, "CITIBIKE_DOCKER_TIMEOUT_SECONDS": "20",
       "CITIBIKE_LAUNCH_LOCK": os.path.join(SCRATCH, "launch.lock"),
       "CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS": "60"}
cfg = j.load_config(ENV)
idle = lambda url: {"activeapps": []}  # noqa: E731
real = j.Docker()
results = []


def ctx(dag, task="probe", attempt=1, run="faults"):
    return j.TaskContext(dag, run, task, attempt)


def record(check, passed, **detail):
    item = {"check": check, "result": "PASS" if passed else "FAIL", **detail}
    results.append(item)
    print(f"[{item['result']}] {check} {json.dumps(detail, default=str)}", flush=True)


def skip(check, why):
    results.append({"check": check, "result": "SKIP", "why": why})
    print(f"[SKIP] {check}: {why}", flush=True)


def sh(argv, timeout=120):
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout)


def state(name):
    """Ground truth, from the real daemon (never through an injected runner)."""
    p = sh(["docker", "inspect", "--type", "container", "--format", "{{.State.Status}}", name])
    return p.stdout.strip() if p.returncode == 0 else "absent"


def detached(context, scenario="sleep"):
    name = j.container_name(context)
    argv = j.build_run_argv(cfg, j.JOBS["probe"], context, name, scenario=scenario)
    argv.insert(argv.index("run") + 1, "-d")
    p = sh(argv)
    assert p.returncode == 0, p.stderr
    wait_state(name, "running")
    return name


def wait_state(name, want, timeout=30):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if state(name) == want:
            return True
        time.sleep(0.2)
    return False


def remove(name):
    if state(name) != "absent":
        sh(["docker", "rm", "-f", name])


def faulty(**faults):
    """A Docker runner that injects faults per docker subcommand, e.g. inspect='down'."""
    def runner(argv, timeout):
        mode = faults.get(argv[1]) if len(argv) > 1 else None
        if mode == "down":
            return subprocess.CompletedProcess(argv, 1, "", DAEMON_DOWN)
        if mode == "timeout":
            raise subprocess.TimeoutExpired(argv, timeout)
        if mode == "oserror":
            raise OSError(2, "No such file or directory: 'docker'")
        if mode == "malformed":
            return subprocess.CompletedProcess(argv, 0, "[{\"Id\": \"abc\", \"State\": ", "")
        if mode == "partial":
            return subprocess.CompletedProcess(argv, 0, "[{}]", "")
        return j._run(argv, timeout)
    return j.Docker(runner)


class EndedClient:
    pid = 0

    def wait(self, timeout=None):
        return 0

    def poll(self):
        return 0


def launcher_proc(context, scenario, deadline, extra=None):
    env = {**os.environ, **ENV, **(extra or {}), "AIRFLOW_CTX_DAG_ID": context.dag_id,
           "AIRFLOW_CTX_DAG_RUN_ID": context.run_id, "AIRFLOW_CTX_TASK_ID": context.task_id,
           "AIRFLOW_CTX_TRY_NUMBER": str(context.try_number)}
    return subprocess.Popen([sys.executable, "-I", LAUNCHER, "run", "probe", "--scenario", scenario,
                             "--deadline-seconds", str(deadline)], env=env, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)


def result_of(output):
    lines = [line for line in output.splitlines() if line.startswith(j.RESULT_PREFIX)]
    return json.loads(lines[-1][len(j.RESULT_PREFIX):]) if lines else None


def check(name):
    def wrap(fn):
        try:
            fn()
        except Exception as exc:  # a crash is a failed safety check, never a pass
            record(name, False, exception=repr(exc)[:500])
        finally:
            for c in sh(["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={args.project}"]).stdout.split():
                sh(["docker", "rm", "-f", c])
        return fn
    return wrap


events = subprocess.Popen(["docker", "events", "--format", "{{json .}}", "--filter", "type=container",
                           "--filter", f"label=com.docker.compose.project={args.project}"],
                          stdout=open(os.path.join(args.out, "docker-events.jsonl"), "w"), text=True)
time.sleep(1)
print(f"launcher {LAUNCHER} (launch lock: {HAS_LOCK}); project {args.project}; Spark stub {STUB_URL}", flush=True)
assert not sh(["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={args.project}"]).stdout.split(), \
    "project already has containers: refusing to reuse it"

try:
    @check("C01 normal run: exit0 succeeds and leaves nothing")
    def _():
        context = ctx("faults_normal")
        out = j.run_job(cfg, context, j.JOBS["probe"], None, "exit0", 30, real, j.StopFlag(), idle)
        record("C01 normal run: exit0 succeeds and leaves nothing",
               out.launcher_exit == 0 and state(j.container_name(context)) == "absent",
               launcher_exit=out.launcher_exit, classification=out.classification)

    for mode, label in (("down", "daemon error"), ("timeout", "timeout"), ("oserror", "CLI not runnable"),
                        ("malformed", "malformed JSON"), ("partial", "partial JSON")):
        title = f"C02 preflight with a running writer and docker inspect {label}: launch refused"

        @check(title)
        def _(mode=mode, title=title):
            writer = detached(ctx("faults_writer"))
            ok, notes = j.preflight(cfg, ctx("faults_intruder"), faulty(inspect=mode), idle)
            record(title, not ok and state(writer) == "running", preflight_ok=ok,
                   writer=state(writer), notes=notes[-2:])

    @check("C03 recovery: healthy Docker sees the writer (blocked), then allows once it is gone")
    def _():
        writer = detached(ctx("faults_writer"))
        blocked, notes = j.preflight(cfg, ctx("faults_intruder"), real, idle)
        remove(writer)
        allowed, notes2 = j.preflight(cfg, ctx("faults_intruder"), real, idle)
        record("C03 recovery: healthy Docker sees the writer (blocked), then allows once it is gone",
               not blocked and allowed, blocked_notes=notes[-1:], allowed=allowed)

    for faults, label in (({"stop": "down", "inspect": "down"}, "stop and inspect fail"),
                          ({"stop": "timeout", "inspect": "timeout"}, "stop and inspect time out"),
                          ({"stop": "down", "inspect": "partial"}, "stop fails, inspect partial")):
        title = f"C04 stop_job when {label}: never confirms a running job as stopped"

        @check(title)
        def _(faults=faults, title=title):
            writer = detached(ctx("faults_writer"))
            try:
                confirmed, notes = j.stop_job(cfg, faulty(**faults), writer, EndedClient(), idle)
            except Exception as exc:
                record(title, False, raised=repr(exc)[:300], writer=state(writer))
                return
            record(title, not (confirmed and state(writer) == "running"), confirmed=confirmed,
                   writer=state(writer), notes=notes[-2:])

    # C05-C07 share one task: attempt 1 is left running by a stop timeout, then retried.
    task = ctx("faults_retry", attempt=1)
    t1 = j.container_name(task)

    @check("C05 docker stop times out during cancellation: structured STOP_UNCONFIRMED, no exception")
    def _():
        flag = j.StopFlag()

        def cancel():
            wait_state(t1, "running")
            flag.set("cancelled")
        threading.Thread(target=cancel, daemon=True).start()
        try:
            out = j.run_job(cfg, task, j.JOBS["probe"], None, "ignore-term", 60, faulty(stop="timeout"), flag, idle)
        except Exception as exc:
            record("C05 docker stop times out during cancellation: structured STOP_UNCONFIRMED, no exception",
                   False, raised=repr(exc)[:300], job=state(t1))
            return
        live = state(t1) == "running"
        record("C05 docker stop times out during cancellation: structured STOP_UNCONFIRMED, no exception",
               (out.launcher_exit == j.EXIT_STOP_UNCONFIRMED) if live else (out.launcher_exit == j.EXIT_STOPPED),
               launcher_exit=out.launcher_exit, classification=out.classification, job=state(t1),
               notes=out.notes[-3:])

    @check("C06/C07 retry of a task whose attempt 1 may still run")
    def _():
        # Attempt 1 left running as after C05 (a fresh one: the check cleanup removed C05's).
        detached(task, "ignore-term")
        t2 = j.container_name(ctx("faults_retry", attempt=2))
        out = j.run_job(cfg, ctx("faults_retry", attempt=2), j.JOBS["probe"], None, "exit0", 30,
                        faulty(stop="down", inspect="down"), j.StopFlag(), idle)
        created = sh(["docker", "events", "--since", "60s", "--until", "0s", "--format", "{{.Actor.Attributes.name}}",
                      "--filter", "event=create", "--filter", f"container={t2}"]).stdout.split()
        record("C06 retry while the earlier attempt's state is unknown: refused, no second writer",
               out.launcher_exit == j.EXIT_BLOCKED and not created and state(t1) == "running",
               launcher_exit=out.launcher_exit, classification=out.classification, attempt1=state(t1),
               attempt2_created=bool(created), notes=out.notes[-2:])
        remove(t2)
        t3 = ctx("faults_retry", attempt=3)
        out = j.run_job(cfg, t3, j.JOBS["probe"], None, "exit0", 30, real, j.StopFlag(), idle)
        record("C07 Docker healthy again: the retry stops attempt 1 first, then runs",
               out.launcher_exit == 0 and state(t1) == "absent", launcher_exit=out.launcher_exit,
               attempt1=state(t1), notes=out.notes[:3])

    @check("C08 launcher killed (SIGKILL) while its job runs: the orphan blocks others, the retry reaps it")
    def _():
        first = ctx("faults_orphan", attempt=1)
        name = j.container_name(first)
        p = launcher_proc(first, "sleep", 120)
        assert wait_state(name, "running", 60), "job did not start"
        os.killpg(p.pid, signal.SIGKILL)   # launcher only: the Compose client has its own session
        p.wait()
        other = launcher_proc(ctx("faults_other"), "exit0", 30)
        other_out = other.communicate(timeout=180)[0]
        retry = launcher_proc(ctx("faults_orphan", attempt=2), "exit0", 30)
        retry_out = retry.communicate(timeout=180)[0]
        record("C08 launcher killed (SIGKILL) while its job runs: the orphan blocks others, the retry reaps it",
               other.returncode == j.EXIT_BLOCKED and retry.returncode == 0 and state(name) == "absent",
               other_exit=other.returncode, retry_exit=retry.returncode, orphan=state(name),
               retry_notes=(result_of(retry_out) or {}).get("notes"))

    @check("C09 four DAGs launch at once (preflight widened by 2 s): exactly one job runs")
    def _():
        Stub.delay = 2.0
        try:
            contexts = [ctx(f"faults_dag_{i}") for i in range(4)]
            procs = [launcher_proc(c, "sleep", 12) for c in contexts]
            outs = [p.communicate(timeout=300)[0] for p in procs]
        finally:
            Stub.delay = 0.0
        codes = [p.returncode for p in procs]
        ran = [c.dag_id for c, o in zip(contexts, outs) if (result_of(o) or {}).get("classification") != "BLOCKED"]
        record("C09 four DAGs launch at once (preflight widened by 2 s): exactly one job runs",
               sorted(codes) == [j.EXIT_BLOCKED] * 3 + [j.EXIT_STOPPED], exits=codes, ran=ran,
               blocked_notes=[(result_of(o) or {}).get("notes", [])[-1:] for o in outs])

    if HAS_LOCK:
        @check("C10 lock holder killed: the lock is released by the kernel, the next launch proceeds")
        def _():
            code = ("import importlib.util,sys,time;s=importlib.util.spec_from_file_location('m',sys.argv[1]);"
                    "m=importlib.util.module_from_spec(s);sys.modules['m']=m;s.loader.exec_module(m);"
                    "l=m.LaunchLock(sys.argv[2]);assert l.acquire(5,m.StopFlag());print('LOCKED',flush=True);time.sleep(600)")
            holder = subprocess.Popen([sys.executable, "-I", "-c", code, LAUNCHER, ENV["CITIBIKE_LAUNCH_LOCK"]],
                                      stdout=subprocess.PIPE, text=True, start_new_session=True)
            assert holder.stdout.readline().strip() == "LOCKED"
            waiting = launcher_proc(ctx("faults_lock_wait"), "exit0", 30, {"CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS": "3"})
            waiting_out = waiting.communicate(timeout=120)[0]
            os.killpg(holder.pid, signal.SIGKILL)
            holder.wait()
            after = launcher_proc(ctx("faults_lock_after"), "exit0", 30)
            after.communicate(timeout=120)
            record("C10 lock holder killed: the lock is released by the kernel, the next launch proceeds",
                   waiting.returncode == j.EXIT_BLOCKED and after.returncode == 0,
                   while_held=waiting.returncode, held_note=(result_of(waiting_out) or {}).get("notes", [])[-1:],
                   after_kill=after.returncode)
    else:
        skip("C10 lock holder killed", "this launcher has no launch lock")
finally:
    time.sleep(2)
    events.terminate()
    events.wait()
    for c in sh(["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={args.project}"]).stdout.split():
        sh(["docker", "rm", "-f", c])
    for net in sh(["docker", "network", "ls", "-q", "--filter", f"label=com.docker.compose.project={args.project}"]).stdout.split():
        sh(["docker", "network", "rm", net])
    stub.shutdown()

# Global: from the real daemon's events, no two probe containers of this project ever ran at once.
spans, open_ = [], {}
for line in open(os.path.join(args.out, "docker-events.jsonl")):
    e = json.loads(line)
    a = e.get("Actor", {}).get("Attributes", {})
    if a.get("com.docker.compose.service") != "air01-probe":
        continue
    if e.get("Action") == "start":
        open_[a["name"]] = e["timeNano"]
    elif e.get("Action") == "die" and a["name"] in open_:
        spans.append((open_.pop(a["name"]), e["timeNano"], a["name"]))
spans += [(t, float("inf"), n) for n, t in open_.items()]
overlaps = [(x[2], y[2]) for i, x in enumerate(spans) for y in spans[i + 1:] if x[0] < y[1] and y[0] < x[1]]
# C02-C04 start a detached writer on purpose while no launch happens; it is never concurrent
# with a launched job unless the launcher let one start next to it.
record("G1 no two probe containers ever ran at once", not overlaps, containers=len(spans), overlaps=overlaps)

json.dump(results, open(os.path.join(args.out, "faults-results.json"), "w"), indent=2)
failed = [r for r in results if r["result"] == "FAIL"]
print(f"AIR-01 lifecycle faults: {sum(r['result'] == 'PASS' for r in results)} passed, {len(failed)} failed, "
      f"{sum(r['result'] == 'SKIP' for r in results)} skipped", flush=True)
sys.exit(1 if failed else 0)
