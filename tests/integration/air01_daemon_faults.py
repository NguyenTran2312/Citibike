#!/usr/bin/env python3
"""AIR-01 launcher against a REAL Docker daemon outage (review F1/F2), on a throwaway daemon.

    python3 tests/integration/air01_daemon_faults.py --out <dir> [--launcher PATH]

A private Docker daemon (docker:dind, project label citibike-air01d-itest, listening on
127.0.0.1 only) receives the probe image; launcher processes talk to it through DOCKER_HOST.
Faults are real and limited to that daemon:

  * frozen daemon: `docker pause` on the dind container (every CLI call hangs, then times out);
  * unavailable daemon: `docker stop` on the dind container (connection refused).

The shared Docker daemon only runs the dind container; the dind container and its anonymous
volume are removed at the end. The Spark master is a local HTTP stub (always idle).
Exit 1 if any check fails.
"""
import argparse
import http.server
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
PROJECT = "citibike-air01d-itest"          # Compose project inside the private daemon
DIND = f"{PROJECT}-dockerd"                # the private daemon's container on the shared daemon
DIND_IMAGE = "docker:29.10.2-dind"
PORT = 52375

parser = argparse.ArgumentParser()
parser.add_argument("--launcher", default=os.path.join(ROOT, "infra/airflow/launcher/citibike_job.py"))
parser.add_argument("--out", required=True)
args = parser.parse_args()
os.makedirs(args.out, exist_ok=True)
SCRATCH = tempfile.mkdtemp(prefix="air01-dind-")
CIDFILE = os.path.join(SCRATCH, "daemon.cid")  # Docker writes the exact ID even if startup fails
HOST_ENV = {k: v for k, v in os.environ.items() if k not in ("DOCKER_HOST", "DOCKER_CONTEXT")}
DIND_ENV = {**HOST_ENV, "DOCKER_HOST": f"tcp://127.0.0.1:{PORT}"}
results = []


class Stub(http.server.BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        body = b'{"activeapps": [], "status": "ALIVE"}'
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


stub = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Stub)
threading.Thread(target=stub.serve_forever, daemon=True).start()
LAUNCH_ENV = {**DIND_ENV, "CITIBIKE_HOST_REPO": ROOT, "CITIBIKE_COMPOSE_PROJECT": PROJECT,
              "CITIBIKE_COMPOSE_FILES": "docker-compose.yml,infra/airflow/compose.launcher.yml,tests/integration/air01.compose.yml",
              "CITIBIKE_ENABLE_TEST_JOBS": "1", "CITIBIKE_STOP_GRACE_SECONDS": "2",
              "CITIBIKE_SPARK_CONFIRM_SECONDS": "1", "CITIBIKE_DOCKER_TIMEOUT_SECONDS": "5",
              "CITIBIKE_SPARK_MASTER_URL": f"http://127.0.0.1:{stub.server_address[1]}",
              "CITIBIKE_LAUNCH_LOCK": os.path.join(SCRATCH, "launch.lock"), "BAT_FIXTURE_DIR": SCRATCH,
              "PYTHONDONTWRITEBYTECODE": "1"}


def host(*argv, timeout=300, check=True):
    p = subprocess.run(["docker", *argv], env=HOST_ENV, capture_output=True, text=True, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f"docker {' '.join(argv)}: {p.stderr.strip()}")
    return p


def dind(*argv, timeout=20):
    try:
        return subprocess.run(["docker", *argv], env=DIND_ENV, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(argv, -1, "", "timeout")


def state(name):
    p = dind("inspect", "--type", "container", "--format", "{{.State.Status}}", name)
    return p.stdout.strip() if p.returncode == 0 else ("absent" if "No such" in p.stderr else "unknown")


def wait(pred, timeout, step=0.3):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(step)
    return False


def daemon_up():
    return dind("info", "--format", "{{.ServerVersion}}", timeout=5).returncode == 0


def record(check, passed, **detail):
    results.append({"check": check, "result": "PASS" if passed else "FAIL", **detail})
    print(f"[{'PASS' if passed else 'FAIL'}] {check} {json.dumps(detail, default=str)}", flush=True)


def name_of(dag, attempt=1, task="probe"):
    sys.path.insert(0, os.path.dirname(args.launcher))
    import citibike_job as j  # noqa: E402
    return j.container_name(j.TaskContext(dag, "dind", task, attempt))


def launcher(dag, scenario, deadline, attempt=1):
    env = {**LAUNCH_ENV, "AIRFLOW_CTX_DAG_ID": dag, "AIRFLOW_CTX_DAG_RUN_ID": "dind",
           "AIRFLOW_CTX_TASK_ID": "probe", "AIRFLOW_CTX_TRY_NUMBER": str(attempt)}
    return subprocess.Popen([sys.executable, "-I", args.launcher, "run", "probe", "--scenario", scenario,
                             "--deadline-seconds", str(deadline)], env=env, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


def finish(p, label, timeout=300):
    t0 = time.monotonic()
    out = p.communicate(timeout=timeout)[0]
    with open(os.path.join(args.out, f"{label}.log"), "w") as f:
        f.write(out)
    res = [line for line in out.splitlines() if line.startswith("CITIBIKE_RESULT ")]
    return p.returncode, (json.loads(res[-1][16:]) if res else {}), time.monotonic() - t0


def events_since(since):
    p = dind("events", "--since", str(since), "--until", str(int(time.time()) + 1), "--format", "{{json .}}",
             "--filter", "type=container", "--filter", "label=com.docker.compose.service=air01-probe", timeout=30)
    return [json.loads(line) for line in p.stdout.splitlines() if line.strip()]


def overlaps(evts):
    spans, open_ = [], {}
    for e in evts:
        n = e["Actor"]["Attributes"]["name"]
        if e["Action"] == "start":
            open_[n] = e["timeNano"]
        elif e["Action"] == "die" and n in open_:
            spans.append((open_.pop(n), e["timeNano"], n))
    spans += [(t, float("inf"), n) for n, t in open_.items()]
    return len(spans), [(a[2], b[2]) for i, a in enumerate(spans) for b in spans[i + 1:] if a[0] < b[1] and b[0] < a[1]]


try:
    if host("ps", "-aq", "--filter", f"name=^{DIND}$").stdout.strip():
        sys.exit(f"{DIND} already exists: refusing to reuse it")
    host("run", "-d", "--cidfile", CIDFILE, "--name", DIND, "--privileged", "--label", f"com.docker.compose.project={PROJECT}",
         "-e", "DOCKER_TLS_CERTDIR=", "-p", f"127.0.0.1:{PORT}:2375", "-v", f"{ROOT}:{ROOT}:ro", DIND_IMAGE,
         "--host=tcp://0.0.0.0:2375")
    assert wait(daemon_up, 90), "private daemon did not start"
    save = subprocess.Popen(["docker", "save", "citibike/python:local"], env=HOST_ENV, stdout=subprocess.PIPE)
    load = subprocess.run(["docker", "load"], env=DIND_ENV, stdin=save.stdout, capture_output=True, text=True)
    save.wait()
    assert load.returncode == 0, load.stderr
    print("private daemon", dind("version", "--format", "{{.Server.Version}}").stdout.strip(), flush=True)

    # Warm up: the probe runs on the private daemon.
    code, res, _ = finish(launcher("dind_warmup", "exit0", 60), "D0 warmup")
    record("D0 normal run on the private daemon", code == 0, launcher_exit=code, classification=res.get("classification"))

    since = int(time.time())
    a_name = name_of("dind_a")
    a = launcher("dind_a", "sleep", 600)
    assert wait(lambda: state(a_name) == "running", 60), "job A did not start"
    host("pause", DIND)
    t0 = time.monotonic()
    a.send_signal(signal.SIGTERM)          # what Airflow on_kill sends
    b = launcher("dind_b", "exit0", 30)    # another DAG asks to launch while the daemon is frozen
    b_code, b_res, _ = finish(b, "D2 launch while frozen")
    a_code, a_res, _ = finish(a, "D1 cancel while frozen")
    a_secs = time.monotonic() - t0
    record("D1 cancellation with a frozen daemon ends, bounded, as STOP_UNCONFIRMED (no false stop)",
           a_code == 68 and a_res.get("classification") == "STOP_UNCONFIRMED" and a_secs < 180,
           launcher_exit=a_code, classification=a_res.get("classification"), seconds=round(a_secs, 1),
           notes=a_res.get("notes", [])[-3:])
    record("D2 launch of another DAG with a frozen daemon is refused",
           b_code == 65 and b_res.get("classification") == "BLOCKED", launcher_exit=b_code,
           notes=b_res.get("notes", [])[-1:])
    host("unpause", DIND)
    assert wait(daemon_up, 60), "daemon did not come back"
    a_after = state(a_name)
    b2_code, b2_res, _ = finish(launcher("dind_b", "exit0", 30, attempt=2), "D3 other DAG after recovery")
    record("D3 daemon back: another DAG is refused while job A still runs (allowed only if A is gone)",
           (b2_code == 65) if a_after == "running" else (b2_code == 0), job_a=a_after, launcher_exit=b2_code,
           notes=b2_res.get("notes", [])[-1:])
    r_code, r_res, _ = finish(launcher("dind_a", "exit0", 30, attempt=2), "D4 retry of A after recovery")
    record("D4 retry of A stops attempt 1 (if still running), then runs", r_code == 0 and state(a_name) == "absent",
           launcher_exit=r_code, job_a_before=a_after, notes=r_res.get("notes", [])[:3])
    b3_code, _, _ = finish(launcher("dind_b", "exit0", 30, attempt=3), "D5 other DAG once A is gone")
    record("D5 the other DAG runs once A is gone", b3_code == 0, launcher_exit=b3_code)
    n, ov = overlaps(events_since(since))
    record("D6 no two probe containers ran at once on the private daemon (D1-D5)", not ov, containers=n, overlaps=ov)

    host("stop", "-t", "5", DIND)
    t0 = time.monotonic()
    u_code, u_res, _ = finish(launcher("dind_c", "exit0", 30), "D7 launch with the daemon down")
    record("D7 launch with the daemon down is refused", u_code == 65, launcher_exit=u_code,
           seconds=round(time.monotonic() - t0, 1), notes=u_res.get("notes", [])[-1:])
    rc_code, rc_res, _ = finish(subprocess.Popen([sys.executable, "-I", args.launcher, "reconcile"],
                                                 env=LAUNCH_ENV, text=True, stdout=subprocess.PIPE,
                                                 stderr=subprocess.STDOUT), "D8 reconcile with the daemon down")
    record("D8 reconcile with the daemon down reports unknown, not clean", rc_code == 65,
           launcher_exit=rc_code, classification=rc_res.get("classification"))
    host("start", DIND)
    assert wait(daemon_up, 90), "daemon did not restart"
    s_code, s_res, _ = finish(launcher("dind_c", "exit0", 30, attempt=2), "D9 launch after the daemon restarts")
    record("D9 launch succeeds once the daemon is back", s_code == 0, launcher_exit=s_code,
           notes=s_res.get("notes", [])[:2])
finally:
    # A refusal or failure before creation leaves no cidfile and owns nothing.
    # Never resolve the reusable name during cleanup: it may now belong to someone else.
    owned_id = ""
    if os.path.isfile(CIDFILE):
        with open(CIDFILE) as f:
            owned_id = f.read().strip()
    if re.fullmatch(r"[0-9a-f]{64}", owned_id):
        host("unpause", owned_id, check=False)
        host("rm", "-f", "-v", owned_id, check=False)
    stub.shutdown()
    json.dump(results, open(os.path.join(args.out, "daemon-faults-results.json"), "w"), indent=2)

failed = [r for r in results if r["result"] == "FAIL"]
print(f"AIR-01 daemon faults: {len(results) - len(failed)} passed, {len(failed)} failed", flush=True)
sys.exit(1 if failed else 0)
