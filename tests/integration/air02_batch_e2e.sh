#!/usr/bin/env bash
# AIR-02 acceptance harness on an EXISTING owned stack.
# feasibility/fixtures/recovery/regression verify pinned actual evidence from an explicit
# index; without it, and for real (Gate R), they remain BLOCKED.
# No compose up/build/down, DAG trigger/clear, daemon refresh, fault injection or cleanup.
#
# Trusted environment: AIR02_{PYTHON,SPARK,AIRFLOW}_IMAGE existing <project>/... tags;
# AIR02_RESOURCE_HOST_DIR and BAT_FIXTURE_DIR existing absolute owned directories;
# AIR02_RESOURCE_INVENTORY actual host inventory; optional AIR02_DESKTOP_PROOF
# fresh Windows/VHDX physical proof. Collector checks native/Desktop quota proofs.
# --resume repeats only safe probes, retaining every prior attempt; never queues work.
set -uo pipefail
export PYTHONDONTWRITEBYTECODE=1
[[ -v AIR02_RESOURCE_INVENTORY ]] || AIR02_RESOURCE_INVENTORY=
[[ -v AIR02_DESKTOP_PROOF ]] || AIR02_DESKTOP_PROOF=
usage() {
  echo 'usage: air02_batch_e2e.sh --gate feasibility|fixtures|recovery|real|regression --project <owned-itest> --output <fresh-absolute-dir> [--months M1,M2,M1] [--evidence-index <absolute-json>] [--resume]'
}
GATE= PROJECT= OUTPUT= MONTH_LIST= EVIDENCE_INDEX= RESUME=0
while (($#)); do
  case "$1" in
    --gate|--project|--output|--months|--evidence-index)
      (($# >= 2)) || { usage >&2; exit 2; }
      case "$1" in --gate) GATE=$2 ;; --project) PROJECT=$2 ;; --output) OUTPUT=$2 ;; --months) MONTH_LIST=$2 ;; --evidence-index) EVIDENCE_INDEX=$2 ;; esac
      shift 2 ;;
    --resume) RESUME=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
case "$GATE" in feasibility|fixtures|recovery|real|regression) ;; *) usage >&2; exit 2 ;; esac
[[ "$PROJECT" =~ ^[a-z0-9][a-z0-9_-]{0,50}-itest$ ]] || { echo 'Refusing unowned project.' >&2; exit 2; }
[[ "$OUTPUT" = /* ]] || { echo 'Output must be absolute.' >&2; exit 2; }
[[ "$GATE" = real || -z "$MONTH_LIST" ]] || { usage >&2; exit 2; }
[[ "$GATE" != real || -z "$EVIDENCE_INDEX" ]] || { usage >&2; exit 2; }
[[ -z "$EVIDENCE_INDEX" || "$EVIDENCE_INDEX" = /* ]] || { usage >&2; exit 2; }
command -v python3 >/dev/null || exit 2
ROOT=$(cd -- "$(dirname -- "$0")/../.." && pwd -P) || exit 2
cd -- "$ROOT" || exit 2
export PYTHONPATH="$ROOT/tests/integration:$ROOT/infra/airflow/launcher:$ROOT"
FILES=(docker-compose.yml infra/airflow/compose.launcher.yml infra/airflow/compose.batch.yml
  tests/integration/bat-fixture.compose.yml tests/integration/air02.compose.yml)
# The Gate B matrix stack has two more test-only overlays; its identity must be rendered with them.
case "$GATE" in fixtures|recovery|regression)
  FILES+=(tests/integration/air02_matrix.compose.yml tests/integration/air02_gateb.compose.yml) ;; esac
export AIR02_E2E_COMPOSE_FILES=$(IFS=,; echo "${FILES[*]}")
export AIR02_COMPOSE_PROJECT="$PROJECT" CITIBIKE_COMPOSE_PROJECT="$PROJECT" CITIBIKE_HOST_REPO="$ROOT"
MONTHS_JSON=$(python3 -B - "$GATE" "$MONTH_LIST" <<'PY'
import json,sys
from air02_contracts import validate_backfill_months
months=validate_backfill_months(sys.argv[2].split(",")) if sys.argv[1]=="real" else ()
if sys.argv[1]=="real" and not (len(months)==3 and months[0]==months[2] and months[0]<months[1]):
    raise SystemExit("real requires scoped M1,M2,M1 with M1<M2; no run queued")
print(json.dumps(list(months)))
PY
) || exit 2
OUTPUT=$(python3 -B - "$OUTPUT" "$ROOT" <<'PY'
import pathlib,sys
path,root=(pathlib.Path(p).resolve() for p in sys.argv[1:])
if path==root or root in path.parents and root/"docs/evidence/air02" not in path.parents:
    raise SystemExit("evidence must be outside source or below docs/evidence/air02")
print(path)
PY
) || exit 2
if ((RESUME)); then
  [[ -d "$OUTPUT" && -f "$OUTPUT/identity.json" ]] || exit 2
else
  [[ ! -e "$OUTPUT" ]] || { echo 'Existing output requires reviewed --resume.' >&2; exit 2; }
  mkdir -- "$OUTPUT" || exit 2
fi
python3 -B - "$ROOT" "$PROJECT" "$GATE" "$MONTHS_JSON" "$OUTPUT" "$RESUME" "$EVIDENCE_INDEX" <<'PY'
import hashlib,json,pathlib,subprocess,sys
repo,project,gate,months,out,resume,evidence_index=sys.argv[1:]
root=pathlib.Path(repo)
from air02_feasibility import candidate_manifest
manifest=candidate_manifest(root)
source=dict(head=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
            tree=subprocess.check_output(["git","rev-parse","HEAD^{tree}"],text=True).strip(),
            files=manifest,sha256=hashlib.sha256(json.dumps(manifest,sort_keys=True).encode()).hexdigest())
index=pathlib.Path(evidence_index) if evidence_index else None
index_hash=hashlib.sha256(index.read_bytes()).hexdigest() if index is not None and index.is_file() and index.stat().st_size<=1048576 else None
value=dict(repo=repo,project=project,gate=gate,months=json.loads(months),source=source,
           evidence_index_path=evidence_index,evidence_index_sha256=index_hash)
target=pathlib.Path(out)/"identity.json"
if resume=="1":
    if json.loads(target.read_text())!=value:
        raise SystemExit("resume identity/source drift; preserve output and use a fresh directory")
else:
    with target.open("x") as stream:
        json.dump(value,stream,sort_keys=True)
PY
[[ $? = 0 ]] || exit 2
ATTEMPT=1
while [[ -e "$OUTPUT/attempt-$ATTEMPT" ]]; do ATTEMPT=$((ATTEMPT+1)); done
LOG_DIR="$OUTPUT/attempt-$ATTEMPT"
mkdir -- "$LOG_DIR" || exit 2
CASES="$LOG_DIR/cases.jsonl"
: > "$CASES"
FINISHED=0
record() {
  python3 -B - "$CASES" "$@" <<'PY'
import json,pathlib,sys
path,name,verdict,actual,elapsed,artifact,reason=sys.argv[1:]
item=dict(case=name,verdict=verdict,expected_exit=0,actual_exit=None if actual=="null" else int(actual),
          elapsed_seconds=int(elapsed),artifact=artifact or None,reason=reason,test_counts=None,skipped=None)
if artifact:
    log=pathlib.Path(path).parent/pathlib.Path(artifact).name
    if log.is_file():
        for line in log.read_text(errors="replace").splitlines():
            if line.startswith("AIR02_TEST_COUNTS "):
                item["test_counts"]=json.loads(line[len("AIR02_TEST_COUNTS "):])
                item["skipped"]=item["test_counts"]["skipped"]
with open(path,"a") as stream:
    stream.write(json.dumps(item,sort_keys=True)+"\n")
print("[%s] %s: %s"%(verdict,name,reason))
PY
}
blocked() { record "$1" BLOCKED null 0 "" "$2"; }
run_case() {
  local name=$1 budget=$2 begin=$SECONDS code verdict
  shift 2
  { printf '%q ' "$@"; printf '\n'; } > "$LOG_DIR/$name.command.txt"
  timeout --signal=TERM --kill-after=10 "$budget" "$@" > "$LOG_DIR/$name.stdout.log" 2> "$LOG_DIR/$name.stderr.log"
  code=$?; verdict=FAIL
  [[ $code = 0 ]] && verdict=PASS
  [[ ( "$name" = feasibility-evidence || "$name" = gate-b-evidence ) && $code = 3 ]] && verdict=BLOCKED
  record "$name" "$verdict" "$code" "$((SECONDS-begin))" "attempt-$ATTEMPT/$name.stdout.log" ""
  return "$code"
}
finish() {
  ((FINISHED)) && return
  FINISHED=1
  python3 -B - "$OUTPUT" "$LOG_DIR" "$ATTEMPT" <<'PY'
import collections,datetime,json,pathlib,sys
out,log=map(pathlib.Path,sys.argv[1:3])
identity=json.loads((out/"identity.json").read_text())
cases=[json.loads(line) for line in (log/"cases.jsonl").read_text().splitlines()]
counts=dict(collections.Counter(item["verdict"] for item in cases))
verdict="FAIL" if counts.get("FAIL") else "INCONCLUSIVE" if counts.get("INCONCLUSIVE") else "BLOCKED"
required={"tools","syntax","pure-contracts","owned-compose","compose-validation","inventory-identity",
          "resource-refresh","archive-resource-proof","runtime-identity","runtime-quiescence","source-stable"}
gate_b=identity["gate"] in ("fixtures","recovery","regression")
required.add("gate-b-evidence" if gate_b else "feasibility-evidence")
selected={item["case"] for item in cases}
verified_path=log/("gate-b-verdict.json" if gate_b else "feasibility-verdict.json")
verified=json.loads(verified_path.read_text()) if verified_path.is_file() else {}
scope="GATE_B_"+identity["gate"].upper() if gate_b else "GATE_A_FEASIBILITY_ONLY"
if (identity["gate"]!="real" and verified.get("scope")==scope and required<=selected and len(selected)==len(cases)
        and all(item["verdict"]=="PASS" for item in cases) and verified.get("verdict")=="PASS"):
    verdict="PASS"
summary=dict(contract_version=1,selector=identity["gate"],project=identity["project"],verdict=verdict,
             acceptance_ready=False,approved_for_scheduler_matrix=False,
              mode="Gate A actual evidence verification only; final independent review required" if identity["gate"]=="feasibility" else "Gate B actual evidence verification only; final independent review required" if gate_b and verdict=="PASS" else "read-only preparation; mandatory runtime matrix incomplete",
              feasibility=verified,
             source=identity["source"],attempt=int(sys.argv[3]),case_counts=counts,cases=cases,
             test_counts={item["case"]:item["test_counts"] for item in cases if item["test_counts"] is not None},
             finished_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
             ac_mapping={"GateA":"OWNER_ACCEPTED_SEPARATELY" if gate_b else "TECHNICAL_PASS_PENDING_FINAL_REVIEW" if verdict=="PASS" else "NOT_ACCEPTED",
                          "GateB":identity["gate"].upper()+"_SELECTOR_TECHNICAL_PASS_PENDING_REVIEW" if gate_b and verdict=="PASS" else "NOT_ACCEPTED" if gate_b else "NOT_EXECUTED", "GateR":"NOT_EXECUTED"},
             image_identity_artifact=str((log/"owned-compose.stdout.log").relative_to(out)),
             artifacts=[str(p.relative_to(out)) for p in sorted(log.iterdir()) if p.is_file()])
data=json.dumps(summary,sort_keys=True,indent=2)+"\n"
(log/"summary.json").write_text(data)
tmp=out/"summary.json.tmp"
tmp.write_text(data); tmp.replace(out/"summary.json")
print("AIR02_E2E_RESULT "+json.dumps(dict(verdict=verdict,acceptance_ready=False,summary=str(out/"summary.json"))))
PY
}
trap 'record interrupted INCONCLUSIVE null 0 "" SIGINT; finish; exit 130' INT
trap 'record interrupted INCONCLUSIVE null 0 "" SIGTERM; finish; exit 143' TERM
trap 'finish' EXIT
run_case tools 60 bash -c 'command -v timeout && python3 --version && docker version --format "{{.Server.Version}}" && docker compose version' || true
run_case syntax 60 python3 -B -c '
import ast,pathlib
for root in ("infra/airflow","tests/airflow","tests/unit","tests/batch"):
    for path in pathlib.Path(root).rglob("*.py"):
        ast.parse(path.read_text(encoding="utf-8"),filename=str(path),feature_version=(3,8))
print("source grammar only; no runtime acceptance")' || true
run_case pure-contracts 300 python3 -B -c '
import json,sys,unittest
suite=unittest.defaultTestLoader.loadTestsFromNames((
"tests.unit.test_air02_contracts","tests.unit.test_air02_resources",
"tests.unit.test_air02_trino","tests.unit.test_air02_lifecycle"))
result=unittest.TextTestRunner(verbosity=2).run(suite)
print("AIR02_TEST_COUNTS "+json.dumps(dict(run=result.testsRun,failures=len(result.failures),
    errors=len(result.errors),skipped=len(result.skipped),python=sys.version),sort_keys=True))
sys.exit(0 if result.testsRun and result.wasSuccessful() and not result.skipped else 1)' || true
DC=(docker compose --project-directory "$ROOT" -p "$PROJECT"
  "${FILES[@]/#/--file=}" --profile tools --profile airflow)
if run_case owned-compose 180 python3 -B - "$ROOT" "$PROJECT" <<'PY'
import json,os,pathlib,re,subprocess,sys
root,project=sys.argv[1:]
def need(value,message):
    if not value:
        raise SystemExit(message)
def call(argv):
    return subprocess.check_output(argv,text=True,timeout=60)
for key in ("AIR02_PYTHON_IMAGE","AIR02_SPARK_IMAGE","AIR02_AIRFLOW_IMAGE"):
    value=os.environ.get(key,"")
    need(value.startswith(project+"/") and ":" in value,key+" must be an explicit owned project tag")
for key in ("AIR02_RESOURCE_HOST_DIR","BAT_FIXTURE_DIR"):
    value=os.environ.get(key,"")
    need(os.path.isabs(value) and pathlib.Path(value).is_dir(),key+" must be an existing absolute owned directory")
files=tuple(os.environ["AIR02_E2E_COMPOSE_FILES"].split(","))
argv=["docker","compose","--project-directory",root,"-p",project]
for name in files:
    need((pathlib.Path(root)/name).is_file(),"missing required Compose file: "+name)
    argv+=["-f",name]
argv+=["--profile","tools","--profile","airflow"]
config=json.loads(call(argv+["config","--format","json"]))
need(config.get("name")==project,"Compose project mismatch")
for kind in ("networks","volumes"):
    for item in config.get(kind,{}).values():
        need(not item.get("external"),"external resource prohibited")
        need(item.get("name","").startswith(project+"_") or item.get("name","").startswith(project+"-"),
             "unowned named "+kind)
images={}
for key in ("AIR02_PYTHON_IMAGE","AIR02_SPARK_IMAGE","AIR02_AIRFLOW_IMAGE"):
    tag=os.environ[key]
    ident=call(["docker","image","inspect",tag,"--format","{{.Id}}"]).strip()
    need(re.fullmatch(r"sha256:[0-9a-f]{64}",ident),"unknown prepared image ID")
    images[tag]=ident
ids=call(argv+["ps","--all","--quiet"]).split()
need(bool(ids),"existing owned stack required; no provisioning performed")
containers=[]
for ident in ids:
    item=json.loads(call(["docker","inspect",ident]))[0]
    labels=item.get("Config",{}).get("Labels",{})
    service=labels.get("com.docker.compose.service")
    need(labels.get("com.docker.compose.project")==project and service in config["services"],"foreign container")
    expected=call(["docker","image","inspect",config["services"][service]["image"],"--format","{{.Id}}"]).strip()
    need(item["Image"]==expected,"service image differs from resolved candidate")
    mounts=[]
    for mount in item.get("Mounts",[]):
        target=mount["Destination"]
        if target=="/var/run/docker.sock":
            need(service=="airflow-scheduler","Docker socket on unexpected service")
        if target in ("/opt/airflow/dags","/opt/airflow/launcher","/opt/project/airflow_jobs","/app"):
            need(mount.get("RW") is False,"writable candidate source mount")
        mounts.append({key:mount.get(key) for key in ("Type","Source","Destination","RW")})
    containers.append(dict(id=item["Id"],service=service,image_id=item["Image"],
                           state=item["State"]["Status"],mounts=mounts))
print(json.dumps(dict(project=project,repo=root,compose_files=list(files),images=images,containers=containers),sort_keys=True))
PY
then
  run_case compose-validation 60 "${DC[@]}" config -q || true
  if [[ -n "$AIR02_RESOURCE_INVENTORY" && "$AIR02_RESOURCE_INVENTORY" = /* && -f "$AIR02_RESOURCE_INVENTORY" ]]; then
    if run_case inventory-identity 30 python3 -B - "$AIR02_RESOURCE_INVENTORY" "$PROJECT" "$ROOT" <<'PY'
import os,pathlib,sys
import air02_resources as resources
inventory=resources.read_report(sys.argv[1])
config=inventory.get("config",{})
expected=os.environ["AIR02_E2E_COMPOSE_FILES"].split(",")
if not (config.get("project")==sys.argv[2] and config.get("repo")==sys.argv[3]
        and config.get("compose_files")==expected):
    raise SystemExit("inventory must bind exactly this project/repo/ordered Compose files")
print("trusted inventory identity matches selected owned environment")
PY
    then
    COLLECT=(python3 -B infra/airflow/tools/air02_resource_check.py --inventory "$AIR02_RESOURCE_INVENTORY"
      --output "$AIR02_RESOURCE_HOST_DIR/attestation.json")
    if [[ -n "$AIR02_DESKTOP_PROOF" ]]; then COLLECT+=(--desktop-proof "$AIR02_DESKTOP_PROOF"); fi
    if run_case resource-refresh 300 "${COLLECT[@]}"; then
      run_case archive-resource-proof 30 python3 -B - "$AIR02_RESOURCE_HOST_DIR/attestation.json" "$LOG_DIR/resource-report.json" <<'PY'
import pathlib,sys
with pathlib.Path(sys.argv[1]).open("rb") as stream:
    data=stream.read(65537)
if len(data)>65536:
    raise SystemExit("oversize resource report")
pathlib.Path(sys.argv[2]).write_bytes(data)
PY
    fi
    else
      blocked resource-refresh 'Inventory identity differs; collector not invoked.'
    fi
  else
    blocked resource-refresh 'Missing actual fresh host inventory/quota evidence; no invented proof or background refresh.'
  fi
else
  blocked owned-runtime-probes 'Owned Compose/images/containers unproved; no runtime probes attempted.'
fi
observe_identity() {
  run_case runtime-identity 210 "${DC[@]}" exec -T airflow-scheduler python3 -B -c '
import json,os,sys
sys.path.insert(0,"/opt/airflow/launcher")
import citibike_job as launcher,air02_launch,air02_resources
cfg=launcher.load_config(dict(os.environ))
print("AIR02_RUNTIME_IDENTITY "+json.dumps(air02_resources.observe_identity(air02_launch.observation_config(cfg)),sort_keys=True))'
}
observe_quiescence() {
  run_case runtime-quiescence 120 "${DC[@]}" exec -T airflow-scheduler python3 -B -c '
import datetime,importlib.util,json,os
from pathlib import Path
path=Path(os.environ["CITIBIKE_HOST_REPO"])/"tests/integration/air02_targeted_fixture.py"
spec=importlib.util.spec_from_file_location("_feasibility_live_fixture",path)
f=importlib.util.module_from_spec(spec);spec.loader.exec_module(f)
value=f.inside("idle")
print("AIR02_RUNTIME_STATE "+json.dumps({"contract_version":1,"observed_at":datetime.datetime.now(datetime.timezone.utc).isoformat(),"observation":value}))'
}
verify_gate_b() {
  if [[ -z "$EVIDENCE_INDEX" || ! -f "$EVIDENCE_INDEX" ]]; then
    blocked gate-b-evidence 'Missing explicit pinned actual Gate B evidence index; no PASS inferred.'
  elif ! observe_identity; then
    blocked gate-b-evidence 'Actual current runtime identity unavailable; evidence not accepted.'
  elif ! run_case runtime-quiescence 120 "${DC[@]}" exec -T airflow-scheduler python3 -B \
      "$ROOT/tests/integration/air02_matrix_evidence.py" --observe; then
    blocked gate-b-evidence 'Current physical/process/metadata observation unavailable.'
  else
    run_case gate-b-evidence 300 python3 -B tests/integration/air02_matrix_evidence.py --gate "$GATE" \
      --evidence-index "$EVIDENCE_INDEX" --runtime-identity "$LOG_DIR/runtime-identity.stdout.log" \
      --runtime-state "$LOG_DIR/runtime-quiescence.stdout.log" --output "$LOG_DIR/gate-b-verdict.json" || true
  fi
}
case "$GATE" in
  feasibility)
    if [[ -n "$EVIDENCE_INDEX" && -f "$EVIDENCE_INDEX" ]]; then
      if observe_identity; then
        if observe_quiescence; then
          run_case feasibility-evidence 180 python3 -B tests/integration/air02_feasibility.py \
            --evidence-index "$EVIDENCE_INDEX" --runtime-identity "$LOG_DIR/runtime-identity.stdout.log" \
            --runtime-state "$LOG_DIR/runtime-quiescence.stdout.log" \
            --output "$LOG_DIR/feasibility-verdict.json" || true
        else
          blocked feasibility-evidence 'Current physical/process/metadata observation unavailable.'
        fi
      else
        blocked feasibility-evidence 'Actual current runtime identity unavailable; evidence not accepted.'
      fi
    else
      blocked feasibility-evidence 'Missing explicit pinned actual evidence index; no PASS inferred.'
    fi ;;
  fixtures|recovery|regression) verify_gate_b ;;
  real)
    printf '%s\n' "$MONTHS_JSON" > "$LOG_DIR/validated-month-plan.json"
    blocked real-prerequisites 'Missing accepted feasibility/fixtures/recovery, official archive provenance and full Bronze union/conflict capacity bounds.'
    blocked real-serial-runs 'Whole-list M1/M2/M1 validated only. No run queued; missing durable run ledger, fresh per-writer operator checkpoints, summaries and pinned comparisons.' ;;
esac
if [[ "$GATE" = real ]]; then
  blocked events-and-quiescence 'Missing full Docker event/TI/job oracle through all-owned quiescent. Empty/missing events never establish PASS.'
fi
run_case source-stable 60 python3 -B - "$OUTPUT/identity.json" "$ROOT" <<'PY'
import hashlib,json,pathlib,sys
identity=json.loads(pathlib.Path(sys.argv[1]).read_text())
root=pathlib.Path(sys.argv[2])
from air02_feasibility import candidate_manifest
actual=candidate_manifest(root)
if actual!=identity["source"]["files"]:
    raise SystemExit("candidate executable bytes/file set changed")
print("recorded candidate bytes and executable file set unchanged")
PY
finish
python3 -B - "$OUTPUT/summary.json" <<'PY'
import json,sys
summary=json.load(open(sys.argv[1]))
sys.exit(0 if summary["selector"]!="real" and summary["verdict"]=="PASS" else 3)
PY
