#!/usr/bin/env python3
"""R1 real-container start races. Delay the Compose client before dispatch, and pause cleanup.
Docker, flock, launcher processes and probe writers are real. Spark is an idle HTTP stub.
Only a unique *-itest project and its exact containers/networks are touched.
"""
import argparse
import http.server
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time


def load(path):
    spec = importlib.util.spec_from_file_location("start_fault_job", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def wait(predicate, seconds=30):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(0.1)
    raise TimeoutError("condition not reached")


def cli(*argv, check=True):
    p = subprocess.run(argv, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=40)
    if check and p.returncode:
        raise RuntimeError(str(argv) + ": " + p.stderr)
    return p


def state(name):
    p = cli("docker", "inspect", name, check=False)
    if p.returncode:
        if "no such" in p.stderr.lower():
            return None
        raise RuntimeError(p.stderr)
    return json.loads(p.stdout)[0]


def result(path):
    lines = Path(path).read_text().splitlines()
    values = [json.loads(l.split(" ", 1)[1]) for l in lines if l.startswith("CITIBIKE_RESULT ")]
    return values[-1] if values else {}


def delay_client(directory, mode, argv):
    directory = Path(directory)
    (directory / "client-pid").write_text(json.dumps({"pid": os.getpid(), "start_ticks": Path("/proc/self/stat").read_text().rsplit(") ", 1)[1].split()[19]}))
    (directory / "client-ready").touch()
    if mode == "client-exit":
        return 0
    wait(lambda: (directory / "dispatch").exists(), 90)
    (directory / "client-dispatched").touch()
    # Preserve output after parent SIGKILL: the deliberately orphaned client still reaches Docker.
    fd = os.open(directory / "delayed-client.log", os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    os.dup2(fd, 1)
    os.dup2(fd, 2)
    os.close(fd)
    os.execvpe(argv[0], argv, os.environ)


def worker(args):
    job = load(args.launcher)
    directory = Path(args.out)
    original = subprocess.Popen
    original_stop = job._stop_outcome
    docker = job.Docker(timeout=5)

    def popen(argv, *a, **kw):
        if argv[:2] == ["docker", "compose"] and "run" in argv:
            argv = [sys.executable, "-B", __file__, "--delay-client", args.out, args.mode, "--", *argv]
        return original(argv, *a, **kw)

    def cleanup(*a, **kw):
        (directory / "cleanup-entered").touch()
        wait(lambda: (directory / "allow-cleanup").exists(), 60)
        if args.mode == "unknown-cleanup":
            def unknown(*a, **kw):
                raise job.DockerError("injected unknown Docker during cleanup")
            docker.call = unknown
        return original_stop(*a, **kw)

    job.subprocess.Popen = popen
    job._stop_outcome = cleanup
    job.START_CONFIRM_SECONDS = 1
    return job.main(["run", "probe", "--scenario", "sleep", "--deadline-seconds", "30"], docker=docker)


class Idle(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        b = b'{"activeapps":[],"status":"ALIVE"}'
        self.send_response(200)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def log_message(self, *args):
        pass


def run(args):
    root = Path(__file__).resolve().parents[2]
    directory = Path(args.out).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    if not args.project.endswith("-itest"):
        raise ValueError("isolated *-itest project required")
    initial = cli("docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + args.project).stdout
    if initial.strip():
        raise ValueError("refusing to reuse a project with containers")
    shared_tags = ["citibike/python:local", "citibike/spark:3.5.6-local", "citibike/airflow:2.10.5-local"]
    shared_before = cli("docker", "image", "inspect", "--format", "{{.Id}}", *shared_tags).stdout
    image = args.project + "/python:air01"
    cli("docker", "image", "tag", "citibike/python:local", image)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Idle)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "CITIBIKE_HOST_REPO": str(root),
           "CITIBIKE_COMPOSE_PROJECT": args.project, "CITIBIKE_ENABLE_TEST_JOBS": "1",
           "CITIBIKE_COMPOSE_FILES": "docker-compose.yml,infra/airflow/compose.launcher.yml,tests/integration/air01.compose.yml",
           "AIR01_PYTHON_IMAGE": image, "BAT_FIXTURE_DIR": str(directory),
           "CITIBIKE_LAUNCH_LOCK": str(directory / "launch.lock"),
           "CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS": "1", "CITIBIKE_STOP_GRACE_SECONDS": "1",
           "CITIBIKE_DOCKER_TIMEOUT_SECONDS": "5", "CITIBIKE_SPARK_CONFIRM_SECONDS": "1",
           "CITIBIKE_SPARK_MASTER_URL": "http://127.0.0.1:" + str(server.server_port),
           "AIRFLOW_CTX_DAG_ID": "r1_first", "AIRFLOW_CTX_DAG_RUN_ID": args.mode,
           "AIRFLOW_CTX_TASK_ID": "probe", "AIRFLOW_CTX_TRY_NUMBER": "1"}
    job = load(args.launcher)
    first_name = job.container_name(job.load_context(env))
    other_env = {**env, "AIRFLOW_CTX_DAG_ID": "r1_second"}
    second_name = job.container_name(job.load_context(other_env))
    records = []
    processes = []
    event_stream = open(directory / "docker-events.jsonl", "w")
    events = subprocess.Popen(["docker", "events", "--filter", "label=com.docker.compose.project=" + args.project,
                               "--filter", "type=container", "--format", "{{json .}}"], stdout=event_stream)
    try:
        with open(directory / "first.log", "w") as first_log, open(directory / "second.log", "w") as second_log:
            first = subprocess.Popen([sys.executable, "-B", __file__, "--worker", "--launcher", args.launcher,
                                      "--out", str(directory), "--mode", args.mode], env=env, stdout=first_log, stderr=subprocess.STDOUT)
            processes.append(first)
            wait(lambda: (directory / "client-ready").exists())
            if args.mode == "kill-prestart":
                first.kill()
                first.wait(timeout=10)
            else:
                if args.mode == "cancel":
                    first.send_signal(signal.SIGTERM)
                wait(lambda: (directory / "cleanup-entered").exists())
            second = subprocess.Popen([sys.executable, "-B", args.launcher, "run", "probe", "--scenario", "sleep",
                                       "--deadline-seconds", "10"], env=other_env, stdout=second_log, stderr=subprocess.STDOUT)
            processes.append(second)
            wait(lambda: second.poll() is not None or bool((state(second_name) or {}).get("State", {}).get("Running")))
            second_started_early = bool((state(second_name) or {}).get("State", {}).get("Running"))
            if args.mode in ("timeout", "cancel", "kill-prestart"):
                (directory / "dispatch").touch()
                wait(lambda: bool((state(first_name) or {}).get("State", {}).get("Running")))
                time.sleep(0.4)
            (directory / "allow-cleanup").touch()
            if args.mode != "kill-prestart":
                first.wait(timeout=50)
            second.wait(timeout=30)
            first_log.flush()
            second_log.flush()
            records.append({"check": "competing DAG refused before first uncertain start settled",
                            "pass": second.returncode == 65 and not second_started_early,
                            "second_exit": second.returncode, "second_started_early": second_started_early})
            if args.mode in ("client-exit", "unknown-cleanup"):
                again = subprocess.run(
                    [sys.executable, "-B", args.launcher, "run", "probe", "--scenario", "exit0", "--deadline-seconds", "10"], env=other_env, text=True, capture_output=True, timeout=20)
                (directory / "after-cleanup.log").write_text(again.stdout + again.stderr)
                records.append({"check": "pending intent blocks after cleanup/client exit", "pass": first.returncode == 68 and again.returncode == 65,
                                "first_exit": first.returncode, "next_exit": again.returncode,
                                "intent_retained": Path(env["CITIBIKE_LAUNCH_LOCK"] + ".pending").exists()})
            if args.mode == "kill-prestart":
                again = subprocess.run([sys.executable, "-B", args.launcher, "run", "probe", "--scenario", "exit0", "--deadline-seconds", "10"], env=other_env, text=True, capture_output=True, timeout=20)
                (directory / "late-start-other.log").write_text(again.stdout + again.stderr)
                retry_env = {**env, "AIRFLOW_CTX_TRY_NUMBER": "2"}
                retry = subprocess.run([sys.executable, "-B", args.launcher, "run", "probe", "--scenario", "exit0", "--deadline-seconds", "10"], env=retry_env, text=True, capture_output=True, timeout=30)
                (directory / "same-task-retry.log").write_text(retry.stdout + retry.stderr)
                records.append({"check": "late real orphan blocks other DAG, own retry reaps before replacement", "pass": again.returncode == 65 and retry.returncode == 0,
                                "other_exit": again.returncode, "retry_exit": retry.returncode})
    finally:
        (directory / "allow-cleanup").touch()
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
        owned = cli("docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + args.project).stdout.split()
        for container_id in owned:
            c = json.loads(cli("docker", "inspect", container_id).stdout)[0]
            assert c["Config"]["Labels"]["com.docker.compose.project"] == args.project
            cli("docker", "rm", "-f", container_id)
        if (directory / "client-pid").exists():
            owner = json.loads((directory / "client-pid").read_text())
            pid = owner["pid"]
            try:
                cmd = Path("/proc") / str(pid) / "cmdline"
                if (cmd.exists() and (Path("/proc") / str(pid) / "stat").read_text().rsplit(") ", 1)[1].split()[19] == owner["start_ticks"]
                        and (str(directory).encode() in cmd.read_bytes() or args.project.encode() in cmd.read_bytes())):
                    os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        time.sleep(0.2)
        events.terminate()
        events.wait(timeout=10)
        event_stream.close()
        server.shutdown()
    shared_after = cli("docker", "image", "inspect", "--format", "{{.Id}}", *shared_tags).stdout
    records.append({"check": "shared image IDs unchanged", "pass": shared_before == shared_after})
    starts = {}
    intervals = []
    for line in (directory / "docker-events.jsonl").read_text().splitlines():
        e = json.loads(line)
        cid = e.get("id", e.get("Actor", {}).get("ID"))
        stamp = e.get("timeNano", int(e.get("time", 0)) * 1000000000)
        action = e.get("Action", e.get("status"))
        if action == "start":
            starts[cid] = stamp
        elif action == "die" and cid in starts:
            intervals.append({"id": cid, "start": starts.pop(cid), "end": stamp})
    overlaps = [(a["id"], b["id"]) for i, a in enumerate(intervals) for b in intervals[i+1:]
                if max(a["start"], b["start"]) < min(a["end"], b["end"])]
    records.append({"check": "real Docker job intervals never overlap", "pass": not overlaps and not starts,
                    "intervals": intervals, "overlaps": overlaps, "unfinished": starts})
    report = {"mode": args.mode, "launcher": args.launcher, "project": args.project,
              "injection": "Compose client dispatch delayed and cleanup scheduling paused; Docker and writer containers real; idle Spark stub",
              "records": records, "pass": all(v["pass"] for v in records)}
    (directory / "result.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--delay-client":
        sys.exit(delay_client(sys.argv[2], sys.argv[3], sys.argv[5:]))
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", action="store_true")
    parser.add_argument("--launcher", required=True)
    parser.add_argument("--project")
    parser.add_argument("--out", required=True)
    parser.add_argument("--mode", choices=["timeout", "cancel", "client-exit", "kill-prestart", "unknown-cleanup"], default="timeout")
    args = parser.parse_args()
    sys.exit(worker(args) if args.worker else run(args))
