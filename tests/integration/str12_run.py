"""Execute bounded STR-12 checks with before/after source and runtime provenance."""
import argparse
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path


def test_result(text):
    matches = list(re.finditer(r"Ran (\d+) tests? in ([\d.]+)s", text))
    if not matches:
        return {"valid": False, "reason": "no completed unittest result"}
    match = matches[-1]
    tail = text[match.end():]
    skipped = re.search(r"skipped=(\d+)", tail)
    result = {"run": int(match[1]), "runner_seconds": float(match[2]),
              "skipped": int(skipped[1]) if skipped else 0,
              "success": bool(re.search(r"^OK(?:\s|$)", tail, re.M))}
    for name in ("failures", "errors"):
        value = re.search(name + r"=(\d+)", tail)
        result[name] = int(value[1]) if value else 0
    result["valid"] = result["run"] > 0 and result["skipped"] == 0 and result["success"]
    return result


def source_changes(before, after):
    return sorted(p for p in set(before) | set(after) if before.get(p) != after.get(p))


def _call(command, timeout=45):
    return subprocess.check_output(command, text=True, encoding="utf-8", stderr=subprocess.PIPE, timeout=timeout).strip()


def snapshot(root, command, containers, images):
    git = [os.getenv("STR12_GIT_EXECUTABLE", "git"), "-c",
           "safe.directory=" + os.getenv("STR12_GIT_ROOT", str(root)),
           "-C", os.getenv("STR12_GIT_ROOT", str(root))]
    files = set()
    for folder in ("streaming", "serving", "ingestion", "tests", "batch"):
        files.update(p for p in (root / folder).rglob("*")
                     if p.is_file() and p.suffix in (".py", ".json", ".jsonl") and "__pycache__" not in p.parts)
    files.update(p for p in (root / "infra").rglob("*") if p.is_file())
    files.update((root / "docs/evidence/str12/2026-12-10").rglob("*"))
    files.update((root / "docker-compose.yml", root / ".github/workflows/str12.yml"))
    sources = {p.relative_to(root).as_posix(): {"bytes": p.stat().st_size,
               "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in sorted(files) if p.is_file()}
    for arg in command:
        path = Path(arg)
        if path.suffix in (".py", ".sh") and path.is_file() and not str(path).startswith(str(root)):
            sources["external:" + str(path)] = {"bytes": path.stat().st_size,
                                                "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    runtime_images = {}
    if containers:
        identifiers = _call(["docker", "compose", "--profile", "*", "ps", "-aq"]).split()
        template = '{"id":{{json .Id}},"image_id":{{json .Image}},"name":{{json .Name}},"state":{{json .State}},"project":{{json (index .Config.Labels "com.docker.compose.project")}}}'
        if identifiers:
            for line in _call(["docker", "inspect", "--format", template, *identifiers]).splitlines():
                value = json.loads(line)
                runtime_images[value.pop("id")] = value
    for image in images:
        runtime_images[image] = {"image_id": _call(["docker", "image", "inspect", "--format", "{{.Id}}", image])}
    return {"git_head": _call(git + ["rev-parse", "HEAD"]),
            "git_branch": _call(git + ["branch", "--show-current"]),
            "git_status": _call(git + ["status", "--porcelain", "-uall"]),
            "sources": sources, "container_images": runtime_images,
            "compose_project": os.getenv("COMPOSE_PROJECT_NAME"),
            "python": sys.version, "platform": platform.platform()}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--timeout-seconds", type=int, required=True)
    parser.add_argument("--no-containers", action="store_true")
    parser.add_argument("--image", action="append", default=[])
    parser.add_argument("--allow-no-unittest", action="store_true")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or args.timeout_seconds <= 0:
        parser.error("a command and positive bounded timeout are required")
    root = Path(__file__).resolve().parents[2]
    destination = Path(args.output)
    destination.mkdir(parents=True, exist_ok=False)
    os.environ.setdefault("PYTHONDONTWRITEBYTECODE", "1")
    before = snapshot(root, command, not args.no_containers, args.image)
    (destination / "source-before.json").write_text(json.dumps(before, indent=2, sort_keys=True), encoding="utf-8")
    started = datetime.now(timezone.utc)
    monotonic = time.monotonic()
    identity = {"command": command, "cwd": str(root), "started_utc": started.isoformat(),
                "runner_command": [sys.executable, *sys.argv], "requires_unittest": not args.allow_no_unittest,
                "timeout_seconds": args.timeout_seconds, "compose_project": os.getenv("COMPOSE_PROJECT_NAME"),
                "github": {key: os.getenv(key) for key in ("GITHUB_SHA", "GITHUB_HEAD_REF", "GITHUB_REF", "GITHUB_EVENT_NAME", "GITHUB_RUN_ID")}}
    event_path = os.getenv("GITHUB_EVENT_PATH")
    if event_path:
        event = json.loads(Path(event_path).read_text(encoding="utf-8"))
        pull = event.get("pull_request", {})
        identity["github"].update(pr_head_sha=pull.get("head", {}).get("sha"),
                                   pr_base_sha=pull.get("base", {}).get("sha"),
                                   synthetic_merge_sha=before["git_head"] if pull else None)
    (destination / "execution.json").write_text(json.dumps(identity, indent=2, sort_keys=True), encoding="utf-8")
    process = subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")
    log = destination / "output.txt"

    def copy_output():
        with log.open("w", encoding="utf-8") as output:
            for line in process.stdout:
                output.write(line)
                output.flush()
                print(line, end="", flush=True)

    thread = threading.Thread(target=copy_output, daemon=True)
    thread.start()
    timed_out = False
    try:
        code = process.wait(timeout=args.timeout_seconds)
    except subprocess.TimeoutExpired:
        timed_out = True
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=15)
        code = 124
    thread.join(timeout=30)
    ended = datetime.now(timezone.utc)
    elapsed = time.monotonic() - monotonic
    parsed = test_result(log.read_text(encoding="utf-8"))
    after = snapshot(root, command, not args.no_containers, args.image)
    (destination / "source-after.json").write_text(json.dumps(after, indent=2, sort_keys=True), encoding="utf-8")
    changes = source_changes(before["sources"], after["sources"])
    success = code == 0 and not timed_out and not changes and before["git_head"] == after["git_head"]
    success = success and before["git_branch"] == after["git_branch"] and before["git_status"] == after["git_status"]
    success = success and (parsed["valid"] or args.allow_no_unittest)
    identity.update(ended_utc=ended.isoformat(), wall_clock_seconds=(ended-started).total_seconds(),
                    monotonic_seconds=elapsed, clock_difference_seconds=(ended-started).total_seconds()-elapsed,
                    child_exit_code=code, timed_out=timed_out, source_changes=changes,
                    git_head_unchanged=before["git_head"] == after["git_head"],
                    git_status_unchanged=before["git_status"] == after["git_status"],
                    tests=parsed, status="PASS" if success else "FAIL")
    (destination / "execution.json").write_text(json.dumps(identity, indent=2, sort_keys=True), encoding="utf-8")
    print("STR12_EXECUTION " + json.dumps({k:v for k,v in identity.items() if k not in ("command", "github")}), flush=True)
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
