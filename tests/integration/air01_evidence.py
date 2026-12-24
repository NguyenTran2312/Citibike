#!/usr/bin/env python3
"""AIR-01 evidence tooling (review F4): inventory of an evidence directory and curation of logs.

    python3 tests/integration/air01_evidence.py inventory <evidence dir> <out.csv>
    python3 tests/integration/air01_evidence.py curate <run dir> <dest dir> <log name>...
    python3 tests/integration/air01_evidence.py manifest <evidence dir>

`*.log` is ignored repository-wide (.gitignore), so raw logs never reach a commit. `curate`
copies the chosen logs as sanitized `.txt` files (the BAT-12/STR-12 convention): machine paths
are replaced by placeholders and trailing whitespace is stripped; nothing else changes. The
sha256 of each original and the replacements made are recorded in curation.json.
"""
import csv
import hashlib
import json
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
HOME = os.path.expanduser("~")
USER = os.path.basename(HOME)

# Order matters: the most specific path first.
SANITIZE = [
    (re.compile(r"/tmp/claude-\d+/[^\s\"']*?/(air01-run\d+)"), r"<run-dir:\1>"),
    (re.compile(r"/tmp/claude-\d+/[^\s\"']*?/scratchpad"), "<scratch>"),
    (re.compile(r"/tmp/air01-[A-Za-z0-9_.-]+"), "<tmp>"),
    (re.compile(re.escape(HOME)), "/home/<user>"),
    (re.compile(r"-home-" + re.escape(USER.replace("_", "-")) + r"-"), "-home-<user>-"),
]
MARKERS = {
    "home_path": re.compile(re.escape(HOME)),
    "username": re.compile(re.escape(USER)),
    "tmp_run_path": re.compile(r"/tmp/(claude-\d+|air01-)"),
    "private_ip": re.compile(r"\b(?:172\.(?:1[6-9]|2\d|3[01])|10|192\.168)\.\d{1,3}\.\d{1,3}\b"),
    "container_or_image_id": re.compile(r"\b[0-9a-f]{64}\b"),
    "credential_assignment": re.compile(r"(?i)\b(?:password|passwd|secret(?:_access_key)?|token|api_key)\b\s*[=:]\s*[^\s,\"'}]{3,}"),
    "email": re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.]+\b"),
}
SETUP = re.compile(r"^(trigger-|unpause|fixture-)|( up| stop| back| started)\.log$")


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def experiment(name):
    m = re.match(r"(?:trigger-)?(E\d+|G\d+|D\d+|C\d+)", name)
    return m.group(1) if m else "harness"


def tracked(path):
    rel = os.path.relpath(path, ROOT)
    return subprocess.run(["git", "-C", ROOT, "ls-files", "--error-unmatch", rel],
                          capture_output=True).returncode == 0


def cmd_inventory(evidence, out_csv):
    docs = {}
    for doc in (os.path.join(evidence, "README.md"), os.path.join(ROOT, "docs", "air01-job-launch.md")):
        if os.path.exists(doc):
            docs[os.path.relpath(doc, ROOT)] = open(doc, encoding="utf-8").read()
    rows = []
    for dirpath, _, names in os.walk(evidence):
        for n in sorted(names):
            path = os.path.join(dirpath, n)
            rel = os.path.relpath(path, evidence)
            text = open(path, encoding="utf-8", errors="replace").read()
            refs = [d for d, body in docs.items() if rel in body or n in body]
            is_tracked = tracked(path)
            if is_tracked:
                role = "committed"
            elif refs:
                role = "cited: supports a claim in the README/ADR"
            elif n == "checks.log":
                role = "supporting: raw output of the global checks (G1-G7)"
            elif n == "launcher-argv.log":
                role = "supporting: G4 (--no-deps on every launch)"
            elif SETUP.search(n):
                role = "redundant: setup or trigger echo, reproducible by rerunning"
            else:
                role = "supporting: per-step output, reproducible by rerunning"
            markers = {k: len(rx.findall(text)) for k, rx in MARKERS.items()}
            rows.append({"path": rel, "bytes": os.path.getsize(path), "sha256": sha256(path),
                         "tracked_in_git": is_tracked, "experiment": experiment(n),
                         "referenced_by": ";".join(refs), "role": role,
                         **{f"markers_{k}": v for k, v in markers.items()}})
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows)} files, {sum(not r['tracked_in_git'] for r in rows)} untracked -> {out_csv}")


def sanitize(text):
    counts = {}
    for rx, repl in SANITIZE:
        text, n = rx.subn(repl, text)
        if n:
            counts[repl] = counts.get(repl, 0) + n
    lines = text.split("\n")
    stripped = sum(1 for line in lines if line != line.rstrip())
    return "\n".join(line.rstrip() for line in lines), counts, stripped


def cmd_curate(run_dir, dest, names):
    os.makedirs(dest, exist_ok=True)
    record_path = os.path.join(dest, "curation.json")
    record = json.load(open(record_path)) if os.path.exists(record_path) else []
    for n in names:
        src = os.path.join(run_dir, n)
        text, counts, stripped = sanitize(open(src, encoding="utf-8", errors="replace").read())
        out_name = re.sub(r"\.(log|out)$", "", n) + ".txt" if not n.endswith((".json", ".jsonl", ".txt")) else n
        with open(os.path.join(dest, out_name), "w", encoding="utf-8") as f:
            f.write(text)
        left = {k: len(rx.findall(text)) for k, rx in MARKERS.items() if k in ("home_path", "username", "email",
                                                                                "credential_assignment")}
        record = [r for r in record if r["file"] != out_name]
        record.append({"file": out_name, "source": n, "source_sha256": sha256(src),
                       "replacements": counts, "trailing_whitespace_lines_stripped": stripped,
                       "remaining_markers": left})
    json.dump(sorted(record, key=lambda r: r["file"]), open(record_path, "w"), indent=2)
    print(f"curated {len(names)} files into {dest}")


def cmd_manifest(evidence):
    files = []
    for dirpath, _, names in os.walk(evidence):
        for n in sorted(names):
            rel = os.path.relpath(os.path.join(dirpath, n), evidence)
            ignored = subprocess.run(["git", "-C", ROOT, "check-ignore", "-q", os.path.join(dirpath, n)]).returncode == 0
            if rel != "manifest.json" and not ignored:   # only what a commit can carry
                files.append({"path": rel, "bytes": os.path.getsize(os.path.join(evidence, rel)),
                              "sha256": sha256(os.path.join(evidence, rel))})
    files.sort(key=lambda f: f["path"])
    json.dump(files, open(os.path.join(evidence, "manifest.json"), "w"), indent=2)
    print(f"manifest: {len(files)} files")


if __name__ == "__main__":
    cmd, rest = sys.argv[1], sys.argv[2:]
    {"inventory": lambda: cmd_inventory(*rest), "curate": lambda: cmd_curate(rest[0], rest[1], rest[2:]),
     "manifest": lambda: cmd_manifest(*rest)}[cmd]()
