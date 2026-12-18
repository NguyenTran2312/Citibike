"""AIR-01 evidence from `docker events --format '{{json .}}'` (host Python, standard library).

  python3 air01_events.py intervals <events.jsonl>          -> JSON per container: start/die/exit
  python3 air01_events.py overlap <events.jsonl>            -> exit 1 if two Batch job containers ran at once
  python3 air01_events.py lifetime <events.jsonl> <name>    -> seconds from start to die of one container
  python3 air01_events.py creates <events.jsonl> <since_ns> -> number of job containers created after since_ns
"""
import json
import sys

GUARDED = {"trip-downloader", "spark-batch", "spark-batch-silver", "dbt", "air01-probe", "air01-spark-probe"}


def load(path):
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def intervals(path):
    out = {}
    for e in load(path):
        if e.get("Type") != "container":
            continue
        attrs = e.get("Actor", {}).get("Attributes", {})
        if attrs.get("com.docker.compose.oneoff") != "True" or attrs.get("com.docker.compose.service") not in GUARDED:
            continue
        name, t, action = attrs.get("name"), e.get("timeNano", 0) / 1e9, e.get("Action") or e.get("status")
        rec = out.setdefault(name, {"service": attrs.get("com.docker.compose.service"),
                                    "job": attrs.get("org.citibike.job"), "task": attrs.get("org.citibike.airflow.task_id"),
                                    "run": attrs.get("org.citibike.airflow.run_id"), "create_ns": e.get("timeNano")})
        if action == "start":
            rec["start"] = t
        elif action == "die":
            rec["die"] = t
            rec["exit"] = attrs.get("exitCode")
    return out


def verify_grace(path, name, grace, max_lifetime):
    """Measure Docker's SIGTERM-to-SIGKILL interval, independently of launch startup."""
    events = [e for e in load(path) if e.get("Actor", {}).get("Attributes", {}).get("name") == name]

    def at(action, signal=None):
        found = [e["timeNano"] for e in events if e.get("Action") == action and
                 (signal is None or e["Actor"]["Attributes"].get("signal") == signal)]
        if len(found) != 1:
            raise ValueError(f"expected one {action}/{signal} event for {name}, got {len(found)}")
        return found[0]

    start, term, killed, died = at("start"), at("kill", "15"), at("kill", "9"), at("die")
    elapsed, lifetime = (killed - term) / 1e9, (died - start) / 1e9
    terminal = [e for e in events if e.get("Action") == "die"]
    print(f"{name}: SIGTERM-to-SIGKILL {elapsed:.6f}s; lifetime {lifetime:.6f}s")
    return (start <= term < killed <= died and grace <= elapsed <= grace + 10
            and lifetime <= max_lifetime
            and terminal[0]["Actor"]["Attributes"].get("exitCode") == "137")


def main(argv):
    if argv[0] == "grace":
        return 0 if verify_grace(argv[1], argv[2], float(argv[3]), float(argv[4])) else 1
    elif argv[0] == "intervals":
        print(json.dumps(intervals(argv[1]), indent=1, sort_keys=True))
    elif argv[0] == "overlap":
        recs = sorted(((r.get("start"), r.get("die", float("inf")), n) for n, r in intervals(argv[1]).items()
                       if r.get("start")), key=lambda x: x[0])
        bad = [(a[2], b[2]) for i, a in enumerate(recs) for b in recs[i + 1:] if b[0] < a[1]]
        print(f"{len(recs)} Batch job containers started; overlapping pairs: {bad}")
        return 1 if bad else 0
    elif argv[0] == "lifetime":
        rec = intervals(argv[1]).get(argv[2], {})
        if "start" not in rec or "die" not in rec:
            print("unknown")
            return 1
        print(f"{rec['die'] - rec['start']:.1f}")
    elif argv[0] == "creates":
        since = int(argv[2])
        print(sum(1 for r in intervals(argv[1]).values() if (r.get("create_ns") or 0) > since))
    elif argv[0] == "name":  # container name the launcher gives <dag> <run_id> <task> <try>
        import importlib.util
        from pathlib import Path
        path = Path(__file__).resolve().parents[2] / "infra" / "airflow" / "launcher" / "citibike_job.py"
        spec = importlib.util.spec_from_file_location("citibike_job", path)
        launcher = importlib.util.module_from_spec(spec)
        sys.modules["citibike_job"] = launcher
        spec.loader.exec_module(launcher)
        dag, run, task, attempt = argv[1:5]
        print(launcher.container_name(launcher.TaskContext(dag, run, task, int(attempt))))
    elif argv[0] == "single-project":  # every job container created anywhere belongs to <project>
        others = [e.get("Actor", {}).get("Attributes", {}) for e in load(argv[1])]
        bad = [(a.get("name"), a.get("com.docker.compose.project")) for a in others
               if a.get("com.docker.compose.project") != argv[2]]
        print(f"{len(others)} job containers created; outside {argv[2]}: {bad}")
        return 1 if bad or not others else 0
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
